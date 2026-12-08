from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest

from aq_next.data.free_market_data import EfinanceAshareProvider, FreeMarketDataError
from aq_next.data.snapshots import SnapshotStore, SourceOrigin


class _FakeHistory:
    def __init__(self, rows):
        self.rows = rows

    def get_quote_history(self, symbols, **kwargs):
        assert symbols == "1.600519"
        assert kwargs["quote_id_mode"] is True
        assert kwargs["klt"] == 101
        assert kwargs["fqt"] in {0, 1}
        assert kwargs["beg"] == "20260916"
        assert kwargs["end"] == "20260917"
        return pd.DataFrame(self.rows)


def _provider(rows):
    provider = object.__new__(EfinanceAshareProvider)
    provider._client = SimpleNamespace(stock=_FakeHistory(rows))
    return provider


def test_efinance_normalizes_raw_and_adjusted_daily_rows_without_promoting_paper():
    provider = _provider([
        {
            "股票名称": "贵州茅台", "股票代码": "600519", "日期": "2026-09-16",
            "开盘": 1273.93, " 收盘": 1258.00, "最高": 1274.98, "最低": 1254.10,
            "成交量": 26235, "成交额": 33000000, "换手率": 0.02,
        }
    ])
    raw = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=False)
    adjusted = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=True)
    assert raw[0].instrument_id == "CN.SH.600519"
    assert raw[0].close == adjusted[0].close
    assert raw[0].adjustment == "RAW_EFINANCE_FQT0"
    assert adjusted[0].adjustment == "EFINANCE_FQT1"
    assert raw[0].provider_id == "efinance-eastmoney@0.5.9"
    assert raw[0].provider_contract_id == "efinance-eastmoney@0.5.9"
    assert raw[0].upstream == "EASTMONEY"
    assert raw[0].source_available_at is None
    assert raw[0].volume == 2623500
    assert raw[0].amount_cny == Decimal("33000000")
    assert raw[0].turnover_rate_pct == Decimal("0.02")
    assert len(raw[0].raw_row_sha256) == 64
    assert provider.capabilities.display is True
    assert provider.capabilities.research is True
    assert provider.capabilities.paper_confirmation is False


def test_efinance_rejects_duplicate_and_wrong_security_rows():
    provider = _provider([
        {
            "股票名称": "贵州茅台", "股票代码": "600519", "日期": "2026-09-16",
            "开盘": 10, " 收盘": 10, "最高": 10, "最低": 10, "成交量": 1,
            "成交额": 1000, "换手率": 0.01,
        },
        {
            "股票名称": "贵州茅台", "股票代码": "600519", "日期": "2026-09-16",
            "开盘": 10, " 收盘": 10, "最高": 10, "最低": 10, "成交量": 1,
            "成交额": 1000, "换手率": 0.01,
        },
    ])
    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917")
    assert failure.value.code == "FREE_DATA_DUPLICATE_ROW"


def test_free_source_failure_is_not_converted_to_empty_or_ready(monkeypatch):
    provider = object.__new__(EfinanceAshareProvider)

    def fail(*_args, **_kwargs):
        raise TimeoutError("upstream")

    provider._client = SimpleNamespace(stock=SimpleNamespace(get_quote_history=fail))
    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917")
    assert failure.value.code == "FREE_DATA_UPSTREAM_UNAVAILABLE"
    assert provider.status()["capabilities"]["PAPER_CONFIRMATION"] is False


def test_daily_source_builds_research_scoped_snapshot_without_paper_promotion(tmp_path, *, isolated_profile_lease_factory):
    provider = _provider([
        {
            "股票名称": "贵州茅台", "股票代码": "600519", "日期": "2026-09-16",
            "开盘": 1273.93, " 收盘": 1258.00, "最高": 1274.98, "最低": 1254.10,
            "成交量": 26235, "成交额": 3300363000, "换手率": 0.2,
        }
    ])
    raw = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=False)
    adjusted = provider.fetch_daily(("600519.SH",), begin="20260916", end="20260917", adjusted=True)
    document = provider.snapshot_document(
        raw, adjusted, snapshot_id="efinance-demo", revision_id="r1",
        snapshot_at=datetime.fromisoformat("2026-09-16T18:00:00+08:00"),
        observed_at=datetime.fromisoformat("2026-09-16T17:00:00+08:00"),
    )
    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(
        document, knowledge_cutoff=datetime.fromisoformat("2026-09-16T18:00:00+08:00"),
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    assert snapshot.status.value == "BLOCKED"
    assert snapshot.research_eligible is True
    assert snapshot.real_data_eligible is False
