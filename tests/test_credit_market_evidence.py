from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
from types import SimpleNamespace

import pytest

from aq_next import paper_runtime_resources
from aq_next.data.akshare_free_market_data import AkshareAshareProvider, MinuteQuote
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.execution.credit_execution import credit_price_floor_from_record
from aq_next.persistence.ledger import ClockReading
from test_credit_execution import _binding


def _reading(value: str, *, origin: str = "WINDOWS_NTP_TIME_WINDOWS_COM@1") -> ClockReading:
    lower = datetime.fromisoformat(value)
    return ClockReading(lower, lower + timedelta(seconds=1), origin)


def _bar(
    event_time: str = "2026-09-24 10:06:00",
    *, instrument_id: str = "CN.SH.600000", close: str = "10.25", volume: int = 1000,
    adjustment: str = "RAW_AKSHARE_SINA", high: str = "10.30",
) -> MinuteQuote:
    symbol = instrument_id.rsplit(".", 1)[-1]
    return MinuteQuote(
        instrument_id, symbol, event_time, "10.20", high, "10.10",
        close, volume, "1025000.00", adjustment,
    )


def _market(
    monkeypatch, readings, rows, *, clock_trusted=True,
    symbols=("600000.SH",),
) -> ObservedPaperMarketData:
    class LeasedClock:
        PROVIDER_ID = "WINDOWS_NTP_TIME_WINDOWS_COM@1"

        def __call__(self):
            return next(readings)

        def status(self):
            return {"trusted": clock_trusted, "provider": self.PROVIDER_ID}

    monkeypatch.setattr(paper_runtime_resources, "WindowsNtpClock", LeasedClock)
    market = ObservedPaperMarketData(symbols, LeasedClock())
    market.provider = AkshareAshareProvider.__new__(AkshareAshareProvider)
    market._intraday = lambda _now, target_date=None, provider=None: tuple(rows)
    return market


def test_observed_paper_market_creates_capacity_free_bound_credit_floor(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (_bar(),),
    )

    record = market.credit_price_floor_record(
        binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
    )
    floor = credit_price_floor_from_record(record, binding)

    assert floor.basis == "PAPER_SIMULATED_BAR_CLOSE"
    assert floor.price == "10.25"
    assert floor.source_provider == "akshare-tencent-sina@1.18.95"
    assert floor.source_record_id == "CN.SH.600000:2026-09-24T10:06:00+08:00"
    assert floor.occurred_at == "2026-09-24T10:06:00+08:00"
    assert floor.available_at == "2026-09-24T10:07:02+08:00"
    assert "executable_quantity" not in record
    assert "volume" not in record
    payload = {
        "instrument_id": "CN.SH.600000", "symbol": "600000",
        "event_time": "2026-09-24 10:06:00", "open": "10.20",
        "high": "10.30", "low": "10.10", "close": "10.25",
        "volume": 1000, "amount": "1025000.00", "source": "SINA",
        "adjustment": "RAW_AKSHARE_SINA",
    }
    expected_hash = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()
    assert record["source_payload_sha256"] == expected_hash


@pytest.mark.parametrize("origin", ["SYSTEM_CLOCK_UNVERIFIED", "SYNTHETIC_VALIDATION_CLOCK"])
def test_credit_floor_rejects_untrusted_clock_reading(monkeypatch, origin):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((_reading("2026-09-24T10:07:00+08:00", origin=origin),)),
        (_bar(),),
    )

    with pytest.raises(PaperMarketDataError, match="TRUSTED_CLOCK_REQUIRED"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )

    market = _market(
        monkeypatch,
        iter((_reading("2026-09-24T10:07:00+08:00"),)),
        (_bar(),),
    )
    market._clock = lambda: _reading("2026-09-24T10:07:00+08:00")
    with pytest.raises(PaperMarketDataError, match="TRUSTED_CLOCK_REQUIRED"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_credit_floor_rejects_spoofed_reader_and_expired_lease(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((_reading("2026-09-24T10:07:00+08:00"),)),
        (_bar(),),
        clock_trusted=False,
    )
    with pytest.raises(PaperMarketDataError, match="TRUSTED_CLOCK_REQUIRED"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_credit_floor_keeps_cloudflare_provider_outside_microsoft_trust_boundary(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading(
                "2026-09-24T10:07:00+08:00",
                origin="WINDOWS_NTP_TIME_CLOUDFLARE_COM@1",
            ),
        )),
        (_bar(),),
    )
    # Model a Cloudflare source using the controlled exact-type stand-in. The
    # credit contract must still compare against its fixed Microsoft class ID.
    market._clock.PROVIDER_ID = "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"

    with pytest.raises(PaperMarketDataError, match="PAPER_CREDIT_TRUSTED_CLOCK_REQUIRED"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


@pytest.mark.parametrize(
    ("rows", "instrument", "target_date", "error"),
    [
        ((_bar("2026-09-24 10:08:00"),), "CN.SH.600000", "2026-09-24", "PRICE_FLOOR_NOT_READY"),
        ((_bar("2026-09-24 10:04:00"),), "CN.SH.600000", "2026-09-24", "PRICE_FLOOR_NOT_READY"),
        ((_bar("2026-09-24 12:00:00"),), "CN.SH.600000", "2026-09-24", "PRICE_FLOOR_NOT_READY"),
        ((_bar(),), "CN.SZ.000001", "2026-09-24", "REQUEST_INVALID"),
        ((_bar(),), "CN.SH.600000", "2026-09-23", "TARGET_DATE_INVALID"),
    ],
)
def test_credit_floor_rejects_stale_future_or_out_of_scope_observations(
    monkeypatch, rows, instrument, target_date, error,
):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        rows,
    )

    with pytest.raises(PaperMarketDataError, match=error):
        market.credit_price_floor_record(
            binding, instrument_id=instrument, target_date=target_date,
        )


def test_credit_floor_rejects_regressing_clock_upper_bound(monkeypatch):
    binding, _ = _binding(simulated=True)
    first_lower = datetime.fromisoformat("2026-09-24T10:07:00+08:00")
    after_lower = datetime.fromisoformat("2026-09-24T10:07:00.100000+08:00")
    market = _market(
        monkeypatch,
        iter((
            ClockReading(first_lower, first_lower + timedelta(seconds=1), "WINDOWS_NTP_TIME_WINDOWS_COM@1"),
            ClockReading(after_lower, after_lower + timedelta(milliseconds=100), "WINDOWS_NTP_TIME_WINDOWS_COM@1"),
        )),
        (_bar(),),
    )

    with pytest.raises(PaperMarketDataError, match="CLOCK_WINDOW_INVALID"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_credit_floor_rejects_provider_replacement_during_fetch(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (_bar(),),
    )
    replacement = EfinanceAshareProvider.__new__(EfinanceAshareProvider)

    def replace_during_fetch(_now, *, target_date=None, provider=None):
        market.provider = replacement
        return (_bar(),)

    market._intraday = replace_during_fetch
    with pytest.raises(PaperMarketDataError, match="SOURCE_CHANGED"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_credit_floor_rejects_duplicate_provider_slots(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (_bar(), _bar(close="10.26")),
    )

    with pytest.raises(PaperMarketDataError, match="SOURCE_ROW_INVALID"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


@pytest.mark.parametrize(
    "row",
    [
        _bar(volume=-1),
        _bar(volume=0),
        _bar(instrument_id="CN.SZ.000001"),
        _bar(adjustment="QFQ_AKSHARE_SINA"),
        _bar(high="10.05"),
    ],
)
def test_credit_floor_rejects_malformed_source_rows(monkeypatch, row):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (row,),
    )

    with pytest.raises(PaperMarketDataError, match="SOURCE_ROW_INVALID"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_credit_floor_rejects_unbound_provider_even_with_valid_rows(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((_reading("2026-09-24T10:07:00+08:00"),)), (_bar(),),
    )
    market.provider = object()

    with pytest.raises(PaperMarketDataError, match="SOURCE_UNAVAILABLE"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_credit_floor_rejects_policy_without_explicit_paper_bar_simulation(monkeypatch):
    binding, _ = _binding(simulated=False)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (_bar(),),
    )

    with pytest.raises(PaperMarketDataError, match="BINDING_INVALID"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


def test_efinance_rows_keep_the_source_adapter_identity(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (),
        symbols=("600000.SH", "000001.SZ"),
    )
    provider = EfinanceAshareProvider.__new__(EfinanceAshareProvider)

    def get_quote_history(quote_id, **_kwargs):
        code = quote_id.split(".", 1)[1]
        return ({
            "股票代码": code, "日期": "2026-09-24 10:06:00",
            "开盘": "10.20", "最高": "10.30", "最低": "10.10",
            "收盘": "10.25", "成交量": "1000",
        },)

    provider._client = SimpleNamespace(
        stock=SimpleNamespace(get_quote_history=get_quote_history),
    )
    market.provider = provider
    market._intraday = ObservedPaperMarketData._intraday.__get__(
        market, ObservedPaperMarketData,
    )

    record = market.credit_price_floor_record(
        binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
    )
    assert record["source_provider"] == "efinance-eastmoney@0.5.9"
    assert record["source_record_id"] == "CN.SH.600000:2026-09-24T10:06:00+08:00"
    assert record["source_payload_sha256"]


def test_akshare_credit_floor_accepts_all_requested_symbols_and_selects_target(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (),
        symbols=("600000.SH", "000001.SZ"),
    )
    provider = AkshareAshareProvider.__new__(AkshareAshareProvider)
    raw_rows = {
        "sh600000": ({
            "day": "2026-09-24 10:06:00", "open": "10.20", "high": "10.30",
            "low": "10.10", "close": "10.25", "volume": 1000, "amount": "1025000.00",
        },),
        "sz000001": ({
            "day": "2026-09-24 10:06:00", "open": "11.20", "high": "11.30",
            "low": "11.10", "close": "11.25", "volume": 2000, "amount": "2250000.00",
        },),
    }
    provider._minute_client = SimpleNamespace(
        fetch_many=lambda symbols, _period: {symbol: raw_rows[symbol] for symbol in symbols},
    )
    market.provider = provider
    market._intraday = ObservedPaperMarketData._intraday.__get__(
        market, ObservedPaperMarketData,
    )

    record = market.credit_price_floor_record(
        binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
    )

    assert record["source_record_id"] == "CN.SH.600000:2026-09-24T10:06:00+08:00"
    assert record["source_provider"] == "akshare-tencent-sina@1.18.95"


def test_credit_floor_rejects_target_outside_bound_execution_policy_before_fetch(monkeypatch):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((_reading("2026-09-24T10:07:00+08:00"),)),
        (),
        symbols=("600000.SH", "000001.SZ"),
    )
    fetches = []
    market._intraday = lambda *args, **kwargs: fetches.append((args, kwargs)) or ()

    with pytest.raises(PaperMarketDataError, match="BINDING_INSTRUMENT_INVALID"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SZ.000001", target_date="2026-09-24",
        )

    assert fetches == []


@pytest.mark.parametrize("volume", [True, -0.5, float("inf")])
def test_efinance_credit_floor_rejects_noncanonical_volume(monkeypatch, volume):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (),
    )
    market.provider = EfinanceAshareProvider.__new__(EfinanceAshareProvider)
    source_row = {
        "instrument_id": "CN.SH.600000",
        "event_time": "2026-09-24 10:06:00", "open": "10.20",
        "high": "10.30", "low": "10.10", "close": "10.25", "volume": volume,
        "source": "EASTMONEY",
        "capacity_qualified": False,
    }
    market._intraday = lambda _now, target_date=None, provider=None: (source_row,)

    with pytest.raises(PaperMarketDataError):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )


@pytest.mark.parametrize("adjustment", [[], {}])
def test_efinance_credit_floor_rejects_unhashable_adjustment(monkeypatch, adjustment):
    binding, _ = _binding(simulated=True)
    market = _market(
        monkeypatch,
        iter((
            _reading("2026-09-24T10:07:00+08:00"),
            _reading("2026-09-24T10:07:01+08:00"),
        )),
        (),
    )
    market.provider = EfinanceAshareProvider.__new__(EfinanceAshareProvider)
    source_row = {
        "instrument_id": "CN.SH.600000",
        "event_time": "2026-09-24 10:06:00", "open": "10.20",
        "high": "10.30", "low": "10.10", "close": "10.25", "volume": 1000,
        "source": "EASTMONEY",
        "capacity_qualified": False,
        "adjustment": adjustment,
    }
    market._intraday = lambda _now, target_date=None, provider=None: (source_row,)

    with pytest.raises(PaperMarketDataError, match="SOURCE_ROW_INVALID"):
        market.credit_price_floor_record(
            binding, instrument_id="CN.SH.600000", target_date="2026-09-24",
        )
