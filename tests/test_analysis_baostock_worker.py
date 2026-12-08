from dataclasses import asdict
from datetime import date
from decimal import Decimal
from functools import partial
import json
import multiprocessing
from pathlib import Path
import time

import pytest

from aq_next.data.analysis_baostock_worker import fetch_baostock_daily_guarded, _quotes
from aq_next.data.free_market_data import DailyQuote, FreeMarketDataError


def _controlled_worker(connection, request, *, marker, stall=False):
    Path(marker).write_text(json.dumps(request), encoding="utf-8")
    if stall:
        time.sleep(15)
        Path(marker + ".late").write_text("late dispatch", encoding="utf-8")
    quote = DailyQuote(
        "CN.SH.600000", "600000", "600000", date(2026, 11, 11),
        Decimal("10"), Decimal("11"), Decimal("9"), Decimal("10.50"),
        1234, "RAW_BAOSTOCK_UNADJUSTED_3", source="BAOSTOCK",
        provider_id="baostock-python-sdk", provider_contract_id="baostock-a-share-daily-history-v1",
        upstream='{"adjustflag":"3","preclose":"10","provider":"baostock-python-sdk","tradestatus":"1"}',
        amount_cny=Decimal("12345.67"),
    )
    connection.send_bytes(json.dumps({"rows": [asdict(quote)]}, default=str).encode())
    connection.close()


def test_spawned_manual_baostock_worker_preserves_daily_quote_types(tmp_path):
    marker = tmp_path / "request.json"
    quotes = fetch_baostock_daily_guarded(
        "600000.SH", begin="2026-11-09", end="2026-11-11", timeout_seconds=10,
        _worker_target=partial(_controlled_worker, marker=str(marker)),
    )
    assert json.loads(marker.read_text()) == {"symbol": "600000.SH", "begin": "2026-11-09", "end": "2026-11-11"}
    assert len(quotes) == 1
    assert quotes[0].trade_date == date(2026, 11, 11)
    assert quotes[0].amount_cny == Decimal("12345.67")
    assert quotes[0].volume == 1234
    assert quotes[0].source_available_at is None
    assert not any(child.name == "aq-manual-baostock" for child in multiprocessing.active_children())


def test_stalled_baostock_worker_is_terminated_before_return(tmp_path):
    marker = tmp_path / "request.json"
    started = time.monotonic()
    with pytest.raises(FreeMarketDataError, match="FREE_DATA_OPERATION_TIMEOUT"):
        fetch_baostock_daily_guarded(
            "600000.SH", begin="2026-11-09", end="2026-11-11", timeout_seconds=2,
            _worker_target=partial(_controlled_worker, marker=str(marker), stall=True),
        )
    assert time.monotonic() - started < 6
    assert not Path(str(marker) + ".late").exists()
    assert not any(child.name == "aq-manual-baostock" for child in multiprocessing.active_children())


def test_unsupported_exchange_is_rejected_before_worker_start(tmp_path):
    marker = tmp_path / "must-not-exist"
    with pytest.raises(FreeMarketDataError, match="BAOSTOCK_EXCHANGE_UNSUPPORTED"):
        fetch_baostock_daily_guarded(
            "830001.BJ", begin="2026-11-09", end="2026-11-11", timeout_seconds=10,
            _worker_target=partial(_controlled_worker, marker=str(marker)),
        )
    assert not marker.exists()


@pytest.mark.parametrize("raw", [b"{}", b'{"rows":[{}]}', b'{"error":"provider-body-secret"}', b"not-json"])
def test_baostock_worker_rejects_invalid_ipc_without_echoing_upstream(raw):
    with pytest.raises(FreeMarketDataError, match="FREE_DATA_WORKER_IPC_INVALID") as raised:
        _quotes(raw)
    assert raw.decode() not in str(raised.value)
