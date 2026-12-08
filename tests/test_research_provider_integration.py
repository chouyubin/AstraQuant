"""Offline integration checks for free research-provider routing and packaging."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import importlib
import json
from pathlib import Path
import tomllib

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
from aq_next.data.free_market_data import (
    BAOSTOCK_PROVIDER_CONTRACT_ID,
    BAOSTOCK_PROVIDER_ID,
    DailyQuote,
    EFINANCE_PROVIDER_ID,
    FreeDataCapabilities,
    FreeMarketDataError,
    HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
    HITHINK_FINANCE_PROVIDER_ID,
    YAHOO_FINANCE_PROVIDER_CONTRACT_ID,
    YAHOO_FINANCE_PROVIDER_ID,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.market_terminal import MarketTerminal, MarketTerminalError
from aq_next.persistence.profile_lease import ProfileLease


ROOT = Path(__file__).resolve().parents[1]
_SOURCE_BINDINGS = {
    "EFINANCE": (EFINANCE_PROVIDER_ID, EFINANCE_PROVIDER_ID, "FIXTURE_EASTMONEY"),
    "AKSHARE": (AKSHARE_PROVIDER_ID, AKSHARE_PROVIDER_ID, "FIXTURE_TENCENT"),
    "BAOSTOCK": (BAOSTOCK_PROVIDER_ID, BAOSTOCK_PROVIDER_CONTRACT_ID, "FIXTURE_BAOSTOCK"),
    "YAHOO_FINANCE": (YAHOO_FINANCE_PROVIDER_ID, YAHOO_FINANCE_PROVIDER_CONTRACT_ID, "FIXTURE_YAHOO"),
    "HITHINK_FINANCE_API": (
        HITHINK_FINANCE_PROVIDER_ID,
        HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
        "FIXTURE_HITHINK",
    ),
}
_ROUTE_CASES = [
    (source_key, value)
    for source_key, (provider_id, _, _) in _SOURCE_BINDINGS.items()
    for value in (source_key, provider_id)
]
_ROUTE_CASES.append(("HITHINK_FINANCE_API", "hithink_finance_api"))
_FACTORY_TARGETS = {
    "EFINANCE": ("aq_next.market_terminal", "EfinanceAshareProvider"),
    "AKSHARE": ("aq_next.market_terminal", "AkshareAshareProvider"),
    "BAOSTOCK": ("aq_next.data.baostock_free_market_data", "BaoStockAshareProvider"),
    "YAHOO_FINANCE": ("aq_next.data.yahoo_free_market_data", "YahooFinanceAshareProvider"),
    "HITHINK_FINANCE_API": ("aq_next.data.hithink_free_market_data", "HithinkAshareProvider"),
}


class _FixtureProvider:
    def __init__(self, source_key: str, *, fail: bool = False) -> None:
        self.source_key = source_key
        self.provider_id, self.provider_contract_id, self.upstream = _SOURCE_BINDINGS[source_key]
        self.fail = fail
        self.fetch_count = 0
        self.capabilities = FreeDataCapabilities(
            display=True,
            research=True,
            paper_confirmation=False,
            reasons=("fixture research-only source",),
            data_domains=("daily_ohlcv",),
            delay_label="UNKNOWN",
        )

    def fetch_daily(self, symbols, *, begin, end, adjusted=False):
        self.fetch_count += 1
        if self.fail:
            raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "fixture offline")
        return (
            DailyQuote(
                instrument_id="CN.SH.600519",
                symbol="600519",
                name="fixture",
                trade_date=date(2026, 10, 8),
                open=Decimal("100.00"),
                high=Decimal("102.00"),
                low=Decimal("99.00"),
                close=Decimal("101.00"),
                volume=1000,
                adjustment="RAW_FIXTURE",
                source=self.upstream,
                provider_id=self.provider_id,
                provider_contract_id=self.provider_contract_id,
                upstream=self.upstream,
                source_available_at=None,
                raw_row_sha256=None,
            ),
        )


def _patch_factory(monkeypatch, source_key: str, factory) -> None:
    module_name, attribute = _FACTORY_TARGETS[source_key]
    module = importlib.import_module(module_name)
    monkeypatch.setattr(module, attribute, factory)


@pytest.mark.parametrize(("source_key", "requested_id"), _ROUTE_CASES)
def test_source_alias_and_stable_id_route_to_one_research_adapter(monkeypatch, source_key, requested_id):
    provider = _FixtureProvider(source_key)
    constructed = []

    def factory():
        constructed.append(source_key)
        return provider

    _patch_factory(monkeypatch, source_key, factory)
    terminal = MarketTerminal(
        wall_clock=lambda: datetime.fromisoformat("2026-10-09T12:00:00+08:00")
    )

    result = terminal.read("600519.SH", interval="1d", limit=20, provider_id=requested_id)

    expected_provider_id, expected_contract_id, _ = _SOURCE_BINDINGS[source_key]
    assert constructed == [source_key]
    assert provider.fetch_count == 1
    assert result["data"]["source_key"] == source_key
    assert result["data"]["provider_id"] == expected_provider_id
    assert result["data"]["provider_contract_id"] == expected_contract_id
    assert result["data"]["paper_confirmation"] is False
    assert result["data"]["paper_data_eligible"] is False
    assert result["data"]["paper_eligibility"] == "NOT_QUALIFIED"
    assert result["data"]["execution_evidence"] is False
    assert result["data"]["source_available_at"] is None
    assert result["data"]["raw_row_sha256"] is None


def test_explicit_provider_failure_does_not_try_default_sources(monkeypatch):
    selected = _FixtureProvider("YAHOO_FINANCE", fail=True)
    selected_constructions = []
    fallback_constructions = []

    def selected_factory():
        selected_constructions.append(True)
        return selected

    def fallback_factory():
        fallback_constructions.append(True)
        return _FixtureProvider("EFINANCE")

    _patch_factory(monkeypatch, "YAHOO_FINANCE", selected_factory)
    monkeypatch.setattr("aq_next.market_terminal.EfinanceAshareProvider", fallback_factory)
    monkeypatch.setattr("aq_next.market_terminal.AkshareAshareProvider", fallback_factory)
    terminal = MarketTerminal(
        wall_clock=lambda: datetime.fromisoformat("2026-10-09T12:00:00+08:00")
    )

    with pytest.raises(MarketTerminalError) as error:
        terminal.read("600519.SH", interval="1d", limit=20, provider_id="YAHOO_FINANCE")

    assert error.value.code == "FREE_DATA_UPSTREAM_UNAVAILABLE"
    assert selected_constructions == [True]
    assert selected.fetch_count == 1
    assert fallback_constructions == []


def test_new_source_settings_keep_paper_eligibility_closed(tmp_path, monkeypatch):
    for name in ("HITHINK_FINANCE_API_KEY", "IFIND_ACCESS_TOKEN", "TUSHARE_TOKEN"):
        monkeypatch.delenv(name, raising=False)

    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        sources = DataSourceSettings(root, profile_lease=lease).list()

    by_id = {source["provider_id"]: source for source in sources}
    for source_key in ("BAOSTOCK", "YAHOO_FINANCE", "HITHINK_FINANCE_API"):
        source = by_id[source_key]
        provider_id, _, _ = _SOURCE_BINDINGS[source_key]
        assert source["adapter_provider_id"] == provider_id
        assert source["display"] is True
        assert source["research"] is True
        assert source["paper_confirmation"] is False
        assert source["paper_eligibility"] == "NOT_QUALIFIED"
        assert source["paper_data_eligible"] is False


def test_market_data_extra_pins_match_desktop_requirements_and_release_sources():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    market_data = {
        canonicalize_name(requirement.name): requirement
        for requirement in map(Requirement, project["optional-dependencies"]["market-data"])
    }
    desktop = {}
    for raw_line in (ROOT / "packaging/desktop_requirements.txt").read_text(encoding="utf-8").splitlines():
        line = raw_line.partition("#")[0].strip()
        if line:
            requirement = Requirement(line)
            desktop[canonicalize_name(requirement.name)] = requirement

    for name in ("baostock", "yfinance"):
        key = canonicalize_name(name)
        declared = market_data[key]
        packaged = desktop[key]
        declared_pins = list(declared.specifier)
        packaged_pins = list(packaged.specifier)
        assert len(declared_pins) == len(packaged_pins) == 1
        assert declared_pins[0].operator == packaged_pins[0].operator == "=="
        assert declared_pins[0].version == packaged_pins[0].version

    manifest = json.loads((ROOT / "packaging/release-sources.json").read_text(encoding="utf-8"))
    for path in (
        "src/aq_next/data/baostock_free_market_data.py",
        "src/aq_next/data/yahoo_free_market_data.py",
        "src/aq_next/data/hithink_free_market_data.py",
    ):
        assert path in manifest["paths"]
