from datetime import date, datetime
import json
from decimal import Decimal
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.request import urlopen

import pytest

from aq_next.data.akshare_free_market_data import MinuteQuote
from aq_next.data.free_market_data import (
    DailyQuote,
    EFINANCE_PROVIDER_ID,
    FreeMarketDataError,
    HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
    HITHINK_FINANCE_PROVIDER_ID,
)
from aq_next.market_terminal import MarketTerminal, MarketTerminalError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_workbench
from aq_next.workbench import Workbench


class FakeProvider:
    provider_id = "fake-observed-provider"

    def __init__(self):
        self.daily_calls = 0
        self.intraday_calls = 0
        self.daily_ranges = []

    def fetch_daily(self, symbols, *, begin, end, adjusted=False):
        self.daily_calls += 1
        self.daily_ranges.append((begin, end))
        assert symbols == ["600519.SH"]
        return (
            DailyQuote("CN.SH.600519", "600519", "贵州茅台", date(2026, 9, 15), Decimal("1200.00"), Decimal("1210.00"), Decimal("1190.00"), Decimal("1205.00"), 1000, "RAW"),
            DailyQuote("CN.SH.600519", "600519", "贵州茅台", date(2026, 9, 16), Decimal("1205.00"), Decimal("1220.00"), Decimal("1200.00"), Decimal("1215.00"), 1200, "RAW"),
        )

    def fetch_intraday(self, symbols, *, begin, end, minutes):
        self.intraday_calls += 1
        return (
            {
                "instrument_id": "CN.SH.600519",
                "event_time": "2026-09-16 09:35:00",
                "open": "1210.00",
                "high": "1212.00",
                "low": "1209.00",
                "close": "1211.00",
                "volume": 100,
                "source": "EASTMONEY",
            },
        )


def test_daily_terminal_returns_observed_ohlcv_and_is_cached():
    provider = FakeProvider()
    terminal = MarketTerminal(provider, clock=lambda: 10.0)

    first = terminal.read("600519.SH", interval="1d", limit=120)
    second = terminal.read("600519.SH", interval="1d", limit=120)

    assert first is second
    assert provider.daily_calls == 1
    assert first["data"] == {
        "origin": "OBSERVED_FREE",
        "provider": "fake-observed-provider",
        "transport": "HTTP_POLL",
        "fresh_at": first["data"]["fresh_at"],
        "display_only": True,
        "execution_evidence": False,
    }
    assert first["bars"][-1]["close"] == "1215.00"
    assert first["quote"]["last"] == "1215.00"
    assert first["quote"]["previous_close"] == "1205.00"
    assert first["quote"]["change"] == "10.00"
    assert first["quote"]["change_pct"] == "0.8298755186721991701244813278"


def test_daily_terminal_bounds_history_to_recent_chart_window():
    provider = FakeProvider()
    fixed_wall_clock = lambda: datetime.fromisoformat("2026-09-24T13:55:42+08:00")

    MarketTerminal(provider, wall_clock=fixed_wall_clock).read("600519.SH", interval="1d", limit=120)

    assert provider.daily_ranges == [("2025-06-01", "2026-09-24")]


def test_intraday_terminal_normalizes_local_event_time():
    provider = FakeProvider()
    result = MarketTerminal(provider).read("600519", interval="5m", limit=20)

    assert provider.intraday_calls == 1
    assert result["symbol"] == "600519.SH"
    assert result["bars"][0]["time"].endswith("+08:00")
    assert result["quote"]["as_of"].startswith("2026-09-16T09:35:00")


def test_chart_distinguishes_open_daily_bar_prior_close_and_stale_intraday():
    class CrossDayProvider(FakeProvider):
        provider_id = EFINANCE_PROVIDER_ID

        def fetch_intraday(self, *args, **kwargs):
            bars = super().fetch_intraday(*args, **kwargs)
            return ({**bars[0], "event_time": "2026-09-15 15:00:00"},)

    now = datetime.fromisoformat("2026-09-16T01:31:00+00:00")
    elapsed = 0.0
    terminal = MarketTerminal(CrossDayProvider(), clock=lambda: elapsed, wall_clock=lambda: now)

    def read(interval):
        return terminal.read("600519.SH", interval=interval, provider_id="EFINANCE")

    daily = read("1d")
    assert [(bar["time"], bar["completion_status"]) for bar in daily["bars"]] == [
        ("2026-09-15", "COMPLETED_BY_POLICY"),
        ("2026-09-16", "UNFINISHED"),
    ]
    assert daily["quote"]["observation_status"] == "UNFINISHED"
    assert daily["quote"]["previous_close"] == "1205.00"

    intraday = read("5m")
    assert intraday["quote"]["as_of"] == "2026-09-15T15:00:00+08:00"
    assert intraday["quote"]["observation_status"] == "STALE"
    assert datetime.fromisoformat(intraday["data"]["fresh_at"]) == now
    assert intraday["data"]["display_only"] is True

    # The display allowance at the next open must not extend into the session.
    now = datetime.fromisoformat("2026-09-16T01:45:00+00:00")
    elapsed = 6.0
    with pytest.raises(MarketTerminalError, match="MARKET_SOURCE_STALE"):
        read("5m")

    now = datetime.fromisoformat("2026-09-16T07:05:00+00:00")
    elapsed = 12.0
    assert read("1d")["quote"]["observation_status"] == "COMPLETED_BY_POLICY"


def test_intraday_terminal_drops_bars_labeled_after_request_clock():
    class FutureBarProvider(FakeProvider):
        def fetch_intraday(self, symbols, *, begin, end, minutes):
            self.intraday_calls += 1
            return tuple({
                "instrument_id": "CN.SH.600519",
                "event_time": f"2026-09-24 {clock_time}",
                "open": "1210.00", "high": "1212.00", "low": "1209.00",
                "close": close, "volume": 100, "source": "SINA",
            } for clock_time, close in (
                ("13:50:00", "1211.00"),
                ("13:55:00", "1211.50"),
                ("14:00:00", "1212.00"),
            ))

    provider = FutureBarProvider()
    fixed_wall_clock = lambda: datetime.fromisoformat("2026-09-24T13:55:42+08:00")
    result = MarketTerminal(provider, wall_clock=fixed_wall_clock).read("600519", interval="5m")

    assert provider.intraday_calls == 1
    assert [bar["time"] for bar in result["bars"]] == [
        "2026-09-24T13:50:00+08:00",
        "2026-09-24T13:55:00+08:00",
    ]
    assert result["quote"]["as_of"] == "2026-09-24T13:55:00+08:00"
    assert result["quote"]["last"] == "1211.50"
    assert result["data"]["execution_evidence"] is False


@pytest.mark.parametrize(
    ("symbol", "interval", "limit", "code"),
    [
        ("600519.XX", "1d", 120, "MARKET_SYMBOL_INVALID"),
        ("600519.SH", "2m", 120, "MARKET_INTERVAL_INVALID"),
        ("600519.SH", "1d", 5, "MARKET_LIMIT_INVALID"),
    ],
)
def test_terminal_rejects_unbounded_or_invalid_requests(symbol, interval, limit, code):
    with pytest.raises(MarketTerminalError) as error:
        MarketTerminal(FakeProvider()).read(symbol, interval=interval, limit=limit)
    assert error.value.code == code


def test_terminal_never_turns_provider_failure_into_a_quote():
    class BrokenProvider(FakeProvider):
        def fetch_daily(self, *args, **kwargs):
            raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "offline")

    with pytest.raises(MarketTerminalError) as error:
        MarketTerminal(BrokenProvider()).read("600519.SH")
    assert error.value.code == "FREE_DATA_UPSTREAM_UNAVAILABLE"


def test_hithink_requires_a_bound_factory_even_when_environment_key_exists(monkeypatch):
    monkeypatch.setenv("HITHINK_FINANCE_API_KEY", "controlled-environment-only")

    with pytest.raises(MarketTerminalError) as error:
        MarketTerminal().read(
            "600519.SH",
            provider_id=HITHINK_FINANCE_PROVIDER_ID,
        )

    assert error.value.code == "HITHINK_PROFILE_BINDING_REQUIRED"


def test_hithink_reads_use_a_fresh_provider_and_never_reuse_display_cache():
    class HithinkFixture(FakeProvider):
        provider_id = HITHINK_FINANCE_PROVIDER_ID
        provider_contract_id = HITHINK_FINANCE_PROVIDER_CONTRACT_ID

    provider_calls = []

    def provider_factory():
        provider = HithinkFixture()
        provider_calls.append(provider)
        return provider

    terminal = MarketTerminal(clock=lambda: 10.0)
    terminal._cache[("600519.SH", "1d", 120, "HITHINK_FINANCE_API")] = (
        9.0,
        {"stale": True},
    )

    first = terminal.read(
        "600519.SH",
        provider_id=HITHINK_FINANCE_PROVIDER_ID,
        hithink_provider_factory=provider_factory,
    )
    second = terminal.read(
        "600519.SH",
        provider_id=HITHINK_FINANCE_PROVIDER_ID,
        hithink_provider_factory=provider_factory,
    )

    assert first is not second
    assert len(provider_calls) == 2
    assert [provider.daily_calls for provider in provider_calls] == [1, 1]
    assert terminal._cache == {}
    assert terminal._provider is None
    assert first["data"]["paper_data_eligible"] is False
    assert first["data"]["execution_evidence"] is False


def test_hithink_rejects_factory_provider_identity_mismatch_before_fetch():
    provider = FakeProvider()

    with pytest.raises(MarketTerminalError) as error:
        MarketTerminal().read(
            "600519.SH",
            provider_id=HITHINK_FINANCE_PROVIDER_ID,
            hithink_provider_factory=lambda: provider,
        )

    assert error.value.code == "HITHINK_PROVIDER_ID_MISMATCH"
    assert provider.daily_calls == 0


def test_hithink_cached_rows_are_not_eligible_for_display_marks():
    terminal = MarketTerminal()
    terminal._cache[("600519.SH", "1d", 120, None)] = (
        9.0,
        {
            "instrument_id": "CN.SH.600519",
            "quote": {"last": "11.00", "as_of": "2026-10-12"},
            "data": {
                "provider": HITHINK_FINANCE_PROVIDER_ID,
                "provider_id": HITHINK_FINANCE_PROVIDER_ID,
                "source_key": "HITHINK_FINANCE_API",
                "display_only": True,
                "execution_evidence": False,
            },
        },
    )

    assert terminal.cached_marks() == {}
    assert terminal._cache == {}


def test_terminal_uses_explicit_akshare_fallback_for_upstream_failure(monkeypatch):
    class BrokenEfinance(FakeProvider):
        provider_id = "efinance-broken"

        def fetch_intraday(self, *args, **kwargs):
            raise FreeMarketDataError("FREE_DATA_INTRADAY_UNAVAILABLE", "offline")

    class AkshareFallback:
        provider_id = "akshare-fallback"

        def fetch_intraday(self, symbols, *, minutes):
            return (
                MinuteQuote(
                    "CN.SH.600519", "600519", "2026-09-16 09:35:00",
                    "1210.00", "1212.00", "1209.00", "1211.00", 100,
                    "121100.00", "RAW_AKSHARE_SINA",
                ),
            )

    monkeypatch.setattr("aq_next.market_terminal.EfinanceAshareProvider", BrokenEfinance)
    monkeypatch.setattr("aq_next.market_terminal.AkshareAshareProvider", AkshareFallback)

    result = MarketTerminal().read("600519.SH", interval="5m", limit=20)
    assert result["data"]["provider"] == "akshare-fallback"
    assert result["bars"][0]["close"] == "1211.00"


def test_auto_source_respects_cooldown_recovers_and_honors_manual_lock(monkeypatch):
    now = [0.0]
    unavailable = [False]

    class Primary(FakeProvider):
        def fetch_daily(self, *args, **kwargs):
            if unavailable[0]:
                self.daily_calls += 1
                raise FreeMarketDataError("FREE_DATA_RATE_LIMITED", "controlled")
            return super().fetch_daily(*args, **kwargs)

    primary, fallback = Primary(), FakeProvider()
    monkeypatch.setattr("aq_next.market_terminal.EfinanceAshareProvider", lambda: primary)
    monkeypatch.setattr("aq_next.market_terminal.AkshareAshareProvider", lambda: fallback)
    terminal = MarketTerminal(
        clock=lambda: now[0], wall_clock=lambda: datetime.fromisoformat("2026-09-16T17:00:00+08:00"),
    )

    def read(at, **options):
        now[0] = at
        return terminal.read("600519.SH", **options)["source_selection"]

    assert read(0)["current_source"] == "EFINANCE"
    assert fallback.daily_calls == 0
    unavailable[0] = True
    failed = read(6)
    assert failed["current_source"] == "AKSHARE"
    assert failed["upstream"] == "TENCENT"
    assert failed["reason_code"] == "FREE_DATA_RATE_LIMITED"
    assert read(12)["current_source"] == "AKSHARE"
    assert primary.daily_calls == 2

    with pytest.raises(MarketTerminalError, match="FREE_DATA_RATE_LIMITED") as error:
        read(12, provider_id="EFINANCE")
    assert error.value.selection["locked_source"] == "EFINANCE"
    assert fallback.daily_calls == 2

    unavailable[0] = False
    assert read(120)["current_source"] == "AKSHARE"
    assert primary.daily_calls == 3  # auto still cooling down
    assert read(126)["current_source"] == "AKSHARE"  # first healthy probe
    recovered = read(132)
    assert recovered["current_source"] == "EFINANCE"
    assert recovered["reason_code"] == "MARKET_SOURCE_RECOVERED"
    assert recovered["data_at"] == "2026-09-16"


def test_auto_source_does_not_retry_another_wrapper_of_the_same_upstream(monkeypatch):
    def offline():
        raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "controlled")

    monkeypatch.setattr("aq_next.market_terminal.EfinanceAshareProvider", offline)
    monkeypatch.setattr("aq_next.market_terminal.AkshareAshareProvider", lambda: pytest.fail("same Eastmoney upstream"))
    with pytest.raises(MarketTerminalError, match="FREE_DATA_UPSTREAM_UNAVAILABLE") as error:
        MarketTerminal().read("920002.BJ")
    assert error.value.selection["state"] == "UNAVAILABLE"
    assert error.value.selection["current_source"] is None


def test_locked_quote_status_retains_last_failure_without_fetching():
    now = 0.0
    failure = None

    class LockedProvider(FakeProvider):
        provider_id = EFINANCE_PROVIDER_ID

        def fetch_daily(self, *args, **kwargs):
            if failure is not None:
                self.daily_calls += 1
                raise FreeMarketDataError(failure, "private upstream detail")
            return super().fetch_daily(*args, **kwargs)

    provider = LockedProvider()
    terminal = MarketTerminal(
        provider, clock=lambda: now,
        wall_clock=lambda: datetime.fromisoformat("2026-09-16T17:00:00+08:00"),
    )
    symbol = "600519.SH"
    source = "EFINANCE"
    quote = terminal.read(symbol, provider_id=source)
    assert quote["source_selection"]["state"] == "READY"

    now = 6.0
    failure = "FREE_DATA_RATE_LIMITED"
    with pytest.raises(MarketTerminalError, match=failure):
        terminal.read(symbol, provider_id=source)

    calls = provider.daily_calls
    status = terminal.cached_source_selection(symbol, "1d", 120, source)
    assert status == {
        "purpose": "QUOTE", "state": "UNAVAILABLE", "current_source": None,
        "upstream": None, "data_at": quote["quote"]["as_of"],
        "reason_code": failure, "locked_source": source.upper(),
    }
    assert terminal.cached_source_selection(symbol, "1d", 20, source)["state"] == "NOT_OBSERVED"
    assert terminal.cached_source_selection(symbol, "1d", 120, None)["state"] == "NOT_OBSERVED"
    assert provider.daily_calls == calls

    failure = "FREE_DATA_RATE_LIMITED: private upstream detail"
    with pytest.raises(MarketTerminalError):
        terminal.read(symbol, provider_id=source)
    assert terminal.cached_source_selection(symbol, "1d", 120, source)["reason_code"] == "MARKET_UPSTREAM_UNAVAILABLE"

    failure = None
    assert terminal.read(symbol, provider_id=source)["source_selection"]["state"] == "READY"
    assert terminal.cached_source_selection(symbol, "1d", 120, source)["reason_code"] is None


def test_market_data_route_is_available_on_the_isolated_product_handler(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "aq_next.market_terminal.EfinanceAshareProvider",
        lambda: FakeProvider(),
    )
    profile_root = tmp_path / "profile"
    lease = ProfileLease.acquire(profile_root)
    bench = None
    server = None
    thread = None
    thread_started = False
    try:
        bench = Workbench(profile_root, profile_lease=lease)
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_workbench(bench))
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        thread_started = True
        with urlopen(
            f"http://127.0.0.1:{server.server_port}/api/market-data?symbol=600519.SH&interval=1d&limit=120",
            timeout=3,
        ) as response:
            payload = response.read().decode("utf-8")
        assert '"display_only": true' in payload
        assert '"close": "1215.00"' in payload
        # The displayed estimate is computed on the server from one exact
        # ledger version and the already fetched quote; no extra source call.
        ledger = {"version": 4, "cash": "10000.00", "available_cash": "9000.00",
                  "lots": [{"instrument_id": "CN.SH.600519", "quantity": 100, "cost": "120000.00"}]}
        monkeypatch.setattr(bench, "status", lambda: {"runtime": {"ledger": ledger}})
        provider = server.market_terminal._provider
        previous_calls = provider.daily_calls
        with urlopen(f"http://127.0.0.1:{server.server_port}/api/market-data?status=1", timeout=3) as response:
            sources = json.load(response)["source_selection"]
        assert sources["QUOTE"]["current_source"] == "EFINANCE"
        assert sources["MINUTE_FILL"]["state"] == "UNAVAILABLE"
        assert sources["MINUTE_FILL"]["current_source"] is None
        assert sources["HISTORICAL_REPLAY"]["state"] == "RUN_SCOPED"
        with urlopen(f"http://127.0.0.1:{server.server_port}/api/workbench", timeout=3) as response:
            state = json.load(response)
        assert state["runtime"]["ledger"] == ledger
        assert state["portfolio"]["ledger_version"] == 4
        assert state["portfolio"]["net_asset_estimate"] == "131500.00"
        assert state["portfolio"]["unrealized_pnl_estimate"] == "1500.00"
        assert state["portfolio"]["execution_authority"] is False
        assert provider.daily_calls == previous_calls
    finally:
        try:
            if server is not None:
                if thread_started:
                    server.shutdown()
                server.server_close()
            if thread_started and thread is not None:
                thread.join(timeout=3)
            if bench is not None:
                bench.close()
        finally:
            lease.close()


@pytest.mark.parametrize("interval,expected", [
    ("1w", [("2026-08-28", "10.00", "11.00", "9.00", "10.50", 100),
            ("2026-09-01", "10.50", "13.00", "10.00", "12.00", 600),
            ("2026-09-07", "12.00", "14.00", "11.00", "13.00", 500)]),
    ("1mo", [("2026-08-31", "10.00", "12.00", "9.00", "11.00", 300),
             ("2026-09-07", "11.00", "14.00", "10.00", "13.00", 900)]),
])
def test_periods_reuse_raw_daily_rows_with_calendar_grouping(interval, expected):
    class PeriodProvider(FakeProvider):
        def fetch_daily(self, symbols, *, begin, end, adjusted=False):
            assert adjusted is False
            self.daily_calls += 1
            self.daily_ranges.append((begin, end))
            values = [
                ("2026-08-28", "10.00", "11.00", "9.00", "10.50", 100),
                ("2026-08-31", "10.50", "12.00", "10.00", "11.00", 200),
                ("2026-09-01", "11.00", "13.00", "10.00", "12.00", 400),
                ("2026-09-07", "12.00", "14.00", "11.00", "13.00", 500),
            ]
            return tuple(DailyQuote("CN.SH.600519", "600519", "CONTROLLED", date.fromisoformat(day),
                                   Decimal(open_), Decimal(high), Decimal(low), Decimal(close), volume, "RAW")
                         for day, open_, high, low, close, volume in reversed(values))

    provider = PeriodProvider()
    terminal = MarketTerminal(provider, wall_clock=lambda: datetime.fromisoformat("2026-09-08T10:00:00+08:00"))
    result = terminal.read("600519.SH", interval=interval)
    # ISO weeks cross a month boundary: Aug31 and Sep1 share the same week.
    actual = [(bar["time"], bar["open"], bar["high"], bar["low"], bar["close"], bar["volume"])
              for bar in result["bars"]]
    assert actual == expected
    if interval == "1w":
        assert result["bars"][1]["period_start"] == "2026-08-31"
        assert result["bars"][1]["period_end"] == "2026-09-06"
    assert all(bar["time"] <= "2026-09-08" for bar in result["bars"])
    assert result["data"]["aggregation"]["price_basis"] == "RAW"
    assert result["data"]["aggregation"]["completeness"] == "NOT_ATTESTED"
    assert result["data"]["execution_evidence"] is False
    assert (date.fromisoformat(provider.daily_ranges[0][1]) - date.fromisoformat(provider.daily_ranges[0][0])).days == 480
    assert result["quote"]["as_of"] == "2026-09-07"


def test_daily_selection_does_not_pin_away_the_intraday_fallback(monkeypatch):
    class Primary(FakeProvider):
        def fetch_intraday(self, *args, **kwargs):
            raise FreeMarketDataError("FREE_DATA_INTRADAY_UNAVAILABLE", "CONTROLLED primary intraday unavailable")

    class Fallback(FakeProvider):
        provider_id = "fallback-observed"

        def fetch_intraday(self, symbols, *, minutes):
            return FakeProvider.fetch_intraday(self, symbols, begin="", end="", minutes=minutes)

    monkeypatch.setattr("aq_next.market_terminal.EfinanceAshareProvider", Primary)
    monkeypatch.setattr("aq_next.market_terminal.AkshareAshareProvider", Fallback)
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-09-18T10:00:00+08:00"))
    assert terminal.read("600519.SH")["data"]["provider"] == "fake-observed-provider"
    assert terminal.read("600519.SH", interval="5m")["data"]["provider"] == "fallback-observed"


@pytest.mark.parametrize("kind", ["future", "old", "duplicate"])
def test_period_source_does_not_accept_future_out_of_window_or_duplicate_days(kind):
    class InvalidProvider(FakeProvider):
        def fetch_daily(self, *args, **kwargs):
            rows = super().fetch_daily(["600519.SH"], begin="", end="")
            from dataclasses import replace
            if kind == "duplicate":
                return rows + rows[:1]
            return (replace(rows[0], trade_date=date(2026, 9, 19) if kind == "future" else date(2020, 1, 1)),)

    terminal = MarketTerminal(InvalidProvider(), wall_clock=lambda: datetime.fromisoformat("2026-09-18T10:00:00+08:00"))
    with pytest.raises(MarketTerminalError, match="MARKET_TIME_INVALID"):
        terminal.read("600519.SH", interval="1w")
