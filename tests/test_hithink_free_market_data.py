"""Offline tests for the non-authorizing HiThink daily-history adapter."""

from __future__ import annotations

from datetime import datetime
import json
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import pytest

from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.hithink_contract import CONTRACT_ID, PROVIDER_ID, HISTORICAL_PRICE_PATH
from aq_next.data.hithink_transport import HithinkTransport, HttpResponse
from aq_next.data.hithink_free_market_data import (
    FORWARD_ADJUSTMENT,
    HITHINK_UPSTREAM,
    MAX_HISTORICAL_SYMBOLS,
    RAW_ADJUSTMENT,
    HithinkAshareProvider,
)


SHANGHAI = ZoneInfo("Asia/Shanghai")


def _millis(day: str, hour: int = 0) -> int:
    value = datetime.fromisoformat(f"{day}T{hour:02d}:00:00+08:00")
    return int(value.timestamp() * 1000)


def _payload(*, code: int = 0, days: tuple[str, ...] = ("2026-10-08",)) -> bytes:
    latest = days[-1] if days else "2026-10-08"
    document = {
        "code": code,
        "message": "ok" if code == 0 else "temporarily throttled",
        "request_id": "request-1",
        "data": {
            "timestamp": _millis(latest, 15),
            "item": [
                {
                    "date_ms": _millis(day),
                    "open_price": 10,
                    "high_price": 12,
                    "low_price": 9,
                    "close_price": 11,
                    "volume": 10000,
                    "turnover": 110000,
                }
                for day in days
            ],
        },
    }
    return json.dumps(document, separators=(",", ":")).encode("utf-8")


class _FakeHttp:
    def __init__(self, outcomes: list[HttpResponse]) -> None:
        self.outcomes = list(outcomes)
        self.calls: list[dict] = []

    def __call__(self, *, url, headers, timeout, max_bytes) -> HttpResponse:
        self.calls.append(
            {"url": url, "headers": dict(headers), "timeout": timeout, "max_bytes": max_bytes}
        )
        if not self.outcomes:
            raise AssertionError("unexpected additional upstream call")
        return self.outcomes.pop(0)


def _clock() -> datetime:
    return datetime.fromisoformat("2026-10-09T01:00:00+00:00")


def _provider(http: _FakeHttp, *, api_key: str | None = "test-only-key", sleeps=None):
    transport = HithinkTransport(api_key=api_key, clock=_clock, transport=http)
    return HithinkAshareProvider(
        transport,
        clock=_clock,
        sleeper=(sleeps.append if sleeps is not None else lambda _seconds: None),
        backoff_seconds=0.25,
    )


def _ok(body: bytes | None = None) -> HttpResponse:
    return HttpResponse(200, {"content-type": "application/json"}, body or _payload())


def test_history_is_bounded_daily_research_with_row_time_left_unknown() -> None:
    http = _FakeHttp([_ok(_payload(days=("2026-10-07", "2026-10-08")))])
    provider = _provider(http)

    rows = provider.fetch_daily(
        ("600519.SH",),
        begin="2026-10-07",
        end="2026-10-08",
        adjusted=False,
    )

    assert len(rows) == 2
    assert rows[0].instrument_id == "CN.SH.600519"
    assert rows[0].symbol == "600519"
    assert rows[0].name == "600519"
    assert rows[0].trade_date.isoformat() == "2026-10-07"
    assert rows[0].volume == 10000
    assert rows[0].adjustment == RAW_ADJUSTMENT
    assert rows[0].source == HITHINK_UPSTREAM
    assert rows[0].provider_id == PROVIDER_ID == "HITHINK_FINANCE_API"
    assert rows[0].provider_contract_id == CONTRACT_ID
    assert rows[0].upstream == HITHINK_UPSTREAM
    assert rows[0].source_available_at is None
    assert rows[0].raw_row_sha256 is None
    assert provider.capabilities.display is True
    assert provider.capabilities.research is True
    assert provider.capabilities.paper_confirmation is False
    assert provider.capabilities.data_domains == ("historical_daily",)
    assert provider.capabilities.delay_label == "UNKNOWN"

    request = urlsplit(http.calls[0]["url"])
    assert request.path == HISTORICAL_PRICE_PATH
    query = parse_qs(request.query)
    assert query["thscode"] == ["600519.SH"]
    assert query["interval"] == ["1d"]
    assert query["adjust"] == ["none"]
    assert "snapshot" not in request.path


def test_adjusted_history_declares_the_forward_adjustment_contract() -> None:
    http = _FakeHttp([_ok()])
    provider = _provider(http)

    rows = provider.fetch_daily(
        ["600519"],
        begin="2026-10-08",
        end="2026-10-08",
        adjusted=True,
    )

    assert len(rows) == 1
    assert rows[0].adjustment == FORWARD_ADJUSTMENT
    assert parse_qs(urlsplit(http.calls[0]["url"]).query)["adjust"] == ["forward"]


def test_missing_key_reports_not_ready_without_dispatch_or_secret_output() -> None:
    http = _FakeHttp([])
    provider = _provider(http, api_key=None)

    assert provider.status()["status"] == "CONFIGURATION_NOT_READY"
    assert provider.status()["key_configured"] is False
    with pytest.raises(FreeMarketDataError, match="HITHINK_CONFIGURATION_NOT_READY"):
        provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")
    assert http.calls == []
    assert "test-only-key" not in repr(provider.status())


@pytest.mark.parametrize(
    ("symbols", "begin", "end"),
    [
        ((), "2026-10-08", "2026-10-08"),
        (("600519.SH", "600519"), "2026-10-08", "2026-10-08"),
        (("600519.BJ",), "2026-10-08", "2026-10-08"),
        (("600519.SH",), "20261008", "2026-10-08"),
        (("600519.SH",), "2026-10-09", "2026-10-08"),
    ],
)
def test_invalid_scope_and_dates_are_rejected_before_dispatch(symbols, begin, end) -> None:
    http = _FakeHttp([])
    provider = _provider(http)

    with pytest.raises(FreeMarketDataError):
        provider.fetch_daily(symbols, begin=begin, end=end)
    assert http.calls == []


def test_requested_scope_is_bounded_before_any_history_request() -> None:
    http = _FakeHttp([])
    provider = _provider(http)
    symbols = tuple(f"{code:06d}.SZ" for code in range(MAX_HISTORICAL_SYMBOLS + 1))

    with pytest.raises(FreeMarketDataError, match="SECURITY_SCOPE_INVALID"):
        provider.fetch_daily(symbols, begin="2026-10-08", end="2026-10-08")
    assert http.calls == []


def test_http_429_uses_bounded_exponential_backoff() -> None:
    http = _FakeHttp(
        [
            HttpResponse(429, {"content-type": "application/json"}, b""),
            _ok(),
        ]
    )
    sleeps: list[float] = []
    provider = _provider(http, sleeps=sleeps)

    rows = provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

    assert len(rows) == 1
    assert len(http.calls) == 2
    assert sleeps == [0.25]


def test_business_4001_uses_bounded_backoff() -> None:
    http = _FakeHttp(
        [
            _ok(_payload(code=4001)),
            _ok(),
        ]
    )
    sleeps: list[float] = []
    provider = _provider(http, sleeps=sleeps)

    rows = provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

    assert len(rows) == 1
    assert len(http.calls) == 2
    assert sleeps == [0.25]


def test_persistent_business_4001_stops_after_configured_attempts() -> None:
    http = _FakeHttp([_ok(_payload(code=4001)) for _ in range(3)])
    sleeps: list[float] = []
    provider = _provider(http, sleeps=sleeps)

    with pytest.raises(FreeMarketDataError, match="HITHINK_RATE_LIMITED"):
        provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

    assert len(http.calls) == 3
    assert sleeps == [0.25, 0.5]


def test_empty_series_is_not_silently_returned_as_complete() -> None:
    http = _FakeHttp([_ok(_payload(days=()))])
    provider = _provider(http)

    with pytest.raises(FreeMarketDataError, match="HITHINK_SYMBOL_NO_DATA"):
        provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

