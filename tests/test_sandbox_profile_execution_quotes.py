from datetime import datetime
import json
from types import SimpleNamespace

import pytest

from aq_next.sandbox_execution_quote import execution_quote_status, read_execution_quote, read_profile_execution_quote
from aq_next.workbench import Workbench


SYMBOL = "002023.SZ"
NOW = datetime.fromisoformat("2026-12-04T10:00:01+08:00")


@pytest.fixture
def bridge(tmp_path):
    directory = tmp_path / "local-sandbox-paper" / "execution-quotes"
    (directory / "snapshots").mkdir(parents=True)
    config = directory / "authorization.json"
    snapshot = directory / "snapshots" / f"{SYMBOL}.json"
    snapshot.write_text(json.dumps({
        "symbol": SYMBOL, "source": "LICENSED_FEED", "kind": "ORDER_BOOK", "price_unit": "CNY",
        "quantity_unit": "SHARE", "adjustment_mode": "RAW", "as_of": "2026-12-04T10:00:00+08:00",
        "trade_date": "2026-12-04", "session": "CONTINUOUS_AM", "observation_id": "source-sequence-1",
        "ask": {"price": "8.01", "available_quantity": 300},
    }), encoding="utf-8")
    return config, snapshot


def test_workbench_worker_reads_only_profile_authorized_book(tmp_path, monkeypatch, bridge):
    config, _snapshot = bridge
    captured = {}

    def sync(**kwargs):
        captured.update(kwargs)
        return kwargs["enabled"]

    monkeypatch.setattr("aq_next.sandbox_multi_agent.sync_autopilot_worker", sync)
    host = object.__new__(Workbench)
    host.root = tmp_path
    store = SimpleNamespace(account_id="account", status=lambda: {"active": True, "pending_order_count": 1})
    team = SimpleNamespace(status=lambda: {"autopilot": {"enabled": False}})
    assert host._sync_local_sandbox_autopilot(store, team)
    fetch = captured["execution_quote_fetcher"]
    assert fetch(SYMBOL) is None

    config.write_text('{"version": 1, "source": "LICENSED_FEED", "sandbox_execution_authorized": true}', encoding="utf-8")
    packet = fetch(SYMBOL)
    quote = read_execution_quote(packet)
    assert quote.observation_id == "source-sequence-1"
    assert execution_quote_status(quote, symbol=SYMBOL, now=NOW, profile_root=tmp_path) == "EXECUTION_QUOTE_AVAILABLE"
    assert "quote" not in packet and "bars" not in packet

    config.write_text('{"version": 1, "source": "LICENSED_FEED", "sandbox_execution_authorized": false}', encoding="utf-8")
    assert fetch(SYMBOL) is None


@pytest.mark.parametrize("change", [
    {"source": "OTHER_SOURCE"}, {"symbol": "600000.SH"}, {"quantity_unit": "LOT"},
    {"ask": {"price": "8.01", "available_quantity": 0}},
])
def test_profile_bridge_rejects_mismatched_or_invalid_snapshots(tmp_path, bridge, change):
    config, snapshot = bridge
    config.write_text('{"version": 1, "source": "LICENSED_FEED", "sandbox_execution_authorized": true}', encoding="utf-8")
    raw = json.loads(snapshot.read_text(encoding="utf-8"))
    snapshot.write_text(json.dumps({**raw, **change}), encoding="utf-8")
    assert read_profile_execution_quote(tmp_path, SYMBOL) is None
