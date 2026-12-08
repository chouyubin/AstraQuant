from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.personal_research_policy import PERSONAL_TENCENT_DAILY, PersonalResearchPolicyError


def test_d041_personal_rejects_sina_before_any_sdk_or_worker(monkeypatch):
    provider = _provider()
    provider._upstream_policy = PERSONAL_TENCENT_DAILY
    calls = []
    provider._attempt_guard = lambda identity: calls.append(identity)
    def forbidden(*args, **kwargs):
        calls.append("external")
        pytest.fail("excluded upstream reached worker or SDK")
    provider._client = SimpleNamespace(stock_zh_a_hist=forbidden, stock_zh_a_hist_tx=forbidden)
    provider._minute_client = SimpleNamespace(fetch=forbidden, fetch_many=forbidden)
    monkeypatch.setattr("aq_next.data.analysis_akshare_worker.fetch_akshare_daily_guarded", forbidden)
    with pytest.raises(PersonalResearchPolicyError, match="PERSONAL_RESEARCH_UPSTREAM_EXCLUDED"):
        provider.fetch_intraday(("600519.SH", "920000.BJ"), minutes=5)
    assert calls == []


def test_d041_personal_constructor_requires_parent_guard_and_never_creates_sina(monkeypatch):
    import sys
    import aq_next.data.akshare_free_market_data as module
    monkeypatch.setattr(module.importlib.metadata, "version", lambda _: module.AKSHARE_VERSION)
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace())
    def forbidden():
        pytest.fail("personal constructor created Sina client")
    monkeypatch.setattr(module, "_VerifiedSinaMinuteClient", forbidden)
    with pytest.raises(ValueError, match="FREE_DATA_POLICY_GUARD_REQUIRED"):
        AkshareAshareProvider(upstream_policy=PERSONAL_TENCENT_DAILY)
    provider = AkshareAshareProvider(upstream_policy=PERSONAL_TENCENT_DAILY, attempt_guard=lambda _: None)
    assert provider._minute_client is None
    assert provider.capabilities.paper_confirmation is False


def test_d041_personal_daily_uses_guarded_worker_and_preserves_tencent_share_units(monkeypatch):
    from aq_next.data.personal_research_policy import validate_personal_research_attempt
    from contextlib import contextmanager
    from test_configured_daily_paper import _d041_identity
    original_rows = _provider().fetch_daily(("600519.SH",), begin="20260916", end="20260917")
    provider = _provider()
    provider._upstream_policy = PERSONAL_TENCENT_DAILY
    events = []
    @contextmanager
    def admission(identity):
        validate_personal_research_attempt(identity)
        events.append(identity["endpoint_role"])
        yield lambda: None
    provider._attempt_guard = admission
    def worker(symbols, **kwargs):
        assert symbols == ("600519.SH",)
        assert kwargs["attempt_guard"] is admission
        assert kwargs["upstream_policy"] == PERSONAL_TENCENT_DAILY
        with kwargs["attempt_guard"](_d041_identity()) as check:
            check()
        return original_rows
    monkeypatch.setattr("aq_next.data.analysis_akshare_worker.fetch_akshare_daily_guarded", worker)
    rows = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917")
    assert events == ["TENCENT_DAILY"]
    assert rows is original_rows
    assert rows[0].volume == 1000 and rows[0].amount_cny == Decimal("10500")
    assert rows[0].upstream == "TENCENT" and len(rows[0].raw_row_sha256) == 64


def test_d041_personal_missing_bj_rejects_partial_batch_in_original_worker_transport(monkeypatch):
    import importlib
    import json
    from aq_next.data.analysis_akshare_worker import _AttemptRequests
    from aq_next.data.free_market_data import FreeMarketDataError
    provider = _provider()
    proxy = _AttemptRequests(None, {"symbols": ("600519.SH", "920000.BJ"), "begin": "2026-09-16",
        "end": "2026-09-17", "timeout_seconds": 5, "upstream_policy": PERSONAL_TENCENT_DAILY})
    for name in ("akshare.stock_feature.stock_hist_em", "akshare.stock_feature.stock_hist_tx", "akshare.index.index_stock_zh"):
        monkeypatch.setattr(importlib.import_module(name), "requests", proxy)
    provider._upstream_policy = PERSONAL_TENCENT_DAILY
    provider._worker_requests = proxy
    provider._attempt_guard = None
    seen = []
    def fetch(url, **kwargs):
        symbol = kwargs["params"]["param"].split(",")[0]
        seen.append(symbol)
        rows = [] if symbol == "bj920000" else [["2026-09-16", "10", "10.5", "11", "9", "10", {}, "1", "1.05"]]
        return SimpleNamespace(text="kline_day2026=" + json.dumps({"data": {symbol: {"day": rows}}}))
    monkeypatch.setattr(proxy, "get", fetch)
    with pytest.raises(FreeMarketDataError, match="Tencent returned no daily rows") as failure:
        provider.fetch_daily(("600519.SH", "920000.BJ"), begin="20260916", end="20260917")
    assert failure.value.code == "FREE_DATA_EMPTY"
    assert seen == ["sh600519", "bj920000"]


def _provider():
    provider = object.__new__(AkshareAshareProvider)
    provider._client = SimpleNamespace(
        stock_zh_a_hist_tx=lambda **kwargs: pd.DataFrame([
            {"date": "2026-09-16", "open": 10, "high": 11, "low": 9, "close": 10.5,
             "volume": 1000, "amount": 10500, "turnover": 0.01}
        ]),
        stock_zh_a_minute=lambda **kwargs: (_ for _ in ()).throw(AssertionError("unbounded AKShare minute wrapper used")),
    )
    provider._minute_client = SimpleNamespace(fetch=lambda symbol, period: ({
        "day": "2026-09-16 14:55:00", "open": 10, "high": 10.1, "low": 9.9,
        "close": 10.0, "volume": 100, "amount": 1000,
    },))
    return provider


def test_akshare_tencent_daily_preserves_source_and_price_basis():
    provider = _provider()
    raw = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917")
    adjusted = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=True)
    assert raw[0].source == "TENCENT"
    assert raw[0].provider_id == "akshare-tencent-sina@1.18.95"
    assert raw[0].provider_contract_id == "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95"
    assert raw[0].upstream == "TENCENT"
    assert raw[0].source_available_at is None
    assert raw[0].volume == 1000
    assert raw[0].amount_cny == Decimal("10500")
    assert raw[0].turnover_rate_pct == Decimal("1.00")
    assert len(raw[0].raw_row_sha256) == 64
    assert raw[0].adjustment == "RAW_AKSHARE_TX"
    assert adjusted[0].adjustment == "AKSHARE_TX_QFQ"
    assert provider.capabilities.paper_confirmation is False


def test_akshare_sina_minute_is_event_timestamped_but_not_capacity_ready():
    row = _provider().fetch_intraday(("600519.SH",), minutes=5)[0]
    assert row.source == "SINA"
    assert row.event_time.endswith("14:55:00")
    assert row.raw_payload_sha256 is not None
    assert len(row.raw_payload_sha256) == 64
