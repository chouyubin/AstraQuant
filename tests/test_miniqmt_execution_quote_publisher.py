from datetime import datetime, timedelta
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace

import pytest

from aq_next.sandbox_execution_quote import read_execution_quote, read_profile_execution_quote


SCRIPT = Path(__file__).resolve().parents[1] / "src/aq_next/static/assets/miniqmt_execution_quotes.py.txt"
PUBLISHER = run_path(str(SCRIPT))
SYMBOL = "002023.SZ"
NOW = datetime.fromisoformat("2026-12-04T10:00:02+08:00")


@pytest.fixture
def local_bridge(tmp_path):
    def command(*args):
        return PUBLISHER["main"](["--profile", str(tmp_path), *args])

    def authorize(unit="LOT_100"):
        assert command("authorize", "--symbols", SYMBOL, "--quantity-unit", unit, "--confirm-market-data-license") == 0
        return PUBLISHER["active_config"](directory / "authorization.json")

    directory = tmp_path / "local-sandbox-paper" / "execution-quotes"
    return command, authorize, directory


def test_fake_xtdata_one_sided_tick_is_reused_then_withdrawn(tmp_path, local_bridge):
    _command, authorize, directory = local_bridge
    config = authorize()
    tick = {
        "timetag": "20261204 10:00:01.234", "openInt": 13, "stockStatus": 0,
        "bidPrice": [0, 7.98], "bidVol": [0, 200], "askPrice": [8.010000000000002], "askVol": [3],
        "lastPrice": 8.00, "volume": 9999,
    }
    calls = []

    def get_full_tick(symbols):
        calls.append(symbols)
        return {SYMBOL: tick}

    xtdata = SimpleNamespace(get_full_tick=get_full_tick)
    assert PUBLISHER["publish_once"](directory, config, xtdata, clock=lambda: NOW)
    packet = read_profile_execution_quote(tmp_path, SYMBOL)
    quote = read_execution_quote(packet)
    assert quote.as_of.isoformat() == "2026-12-04T10:00:01.234000+08:00"
    assert quote.ask.available_quantity == 300 and quote.bid is None
    snapshot = directory / "snapshots" / f"{SYMBOL}.json"
    modified_at = snapshot.stat().st_mtime_ns
    assert PUBLISHER["publish_once"](directory, config, xtdata, clock=lambda: NOW + timedelta(seconds=1))
    assert snapshot.stat().st_mtime_ns == modified_at
    assert read_profile_execution_quote(tmp_path, SYMBOL) == packet

    assert PUBLISHER["publish_once"](directory, config, xtdata, clock=lambda: NOW + timedelta(seconds=61))
    assert read_profile_execution_quote(tmp_path, SYMBOL) is None
    assert calls == [[SYMBOL]] * 3


def test_revoked_or_replaced_authorization_blocks_old_process_and_snapshot(tmp_path, local_bridge):
    command, authorize, directory = local_bridge
    config = authorize("SHARE")
    tick = {"time": int((NOW - timedelta(seconds=1)).timestamp() * 1000), "openInt": 13,
            "bidPrice": [7.99], "bidVol": [10], "askPrice": [8.01], "askVol": [11]}
    xtdata = SimpleNamespace(get_full_tick=lambda _symbols: {SYMBOL: tick})
    assert PUBLISHER["publish_once"](directory, config, xtdata, clock=lambda: NOW)
    first = read_execution_quote(read_profile_execution_quote(tmp_path, SYMBOL))
    assert first.ask.available_quantity == 11

    def revoke_during_fetch(symbols):
        assert command("revoke") == 0
        return xtdata.get_full_tick(symbols)

    assert not PUBLISHER["publish_once"](directory, config, SimpleNamespace(get_full_tick=revoke_during_fetch), clock=lambda: NOW)
    assert read_profile_execution_quote(tmp_path, SYMBOL) is None
    new_config = authorize("SHARE")
    assert not PUBLISHER["publish_once"](directory, config, xtdata, clock=lambda: NOW)
    assert read_profile_execution_quote(tmp_path, SYMBOL) is None
    assert PUBLISHER["publish_once"](directory, new_config, xtdata, clock=lambda: NOW)
    new = read_execution_quote(read_profile_execution_quote(tmp_path, SYMBOL))
    assert new.observation_id == first.observation_id


def test_authorization_requires_explicit_confirmation_and_quantity_unit(local_bridge):
    command, _authorize, directory = local_bridge
    with pytest.raises(SystemExit):
        command("authorize", "--symbols", SYMBOL, "--quantity-unit", "SHARE")
    with pytest.raises(SystemExit):
        command("authorize", "--symbols", SYMBOL, "--confirm-market-data-license")
    assert not (directory / "authorization.json").exists()


@pytest.mark.parametrize("fields", [
    {"openInt": 17}, {"timetag": "20261204 10:00:03"}, {"timetag": "20261204"},
    {"askVol": [0]}, {"askPrice": [8.005]}, {"askVol": [5.5]},
])
def test_invalid_source_fields_never_make_a_book(fields):
    tick = {"timetag": "20261204 10:00:01", "openInt": 13, "askPrice": [8.01], "askVol": [20]}
    assert PUBLISHER["build_snapshot"](SYMBOL, {**tick, **fields}, "SHARE", NOW, "generation") is None
