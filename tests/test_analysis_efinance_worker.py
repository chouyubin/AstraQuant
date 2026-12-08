"""Real spawned EF worker with child-only controlled HTTP transport."""
from functools import partial
import json
import multiprocessing
from pathlib import Path
from threading import enumerate as enumerate_threads
import time

import pytest

from aq_next.data.analysis_efinance_worker import fetch_efinance_response_guarded
from aq_next.data.free_market_data import FreeMarketDataError


def _query():
    return {
        "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        "beg": "20261008", "end": "20261008", "rtntype": "6",
        "secid": "1.600519", "klt": "101", "fqt": "0",
    }


def _controlled_efinance_worker(connection, query, timeout_seconds, *, marker,
                                status=200, stall=None):
    """Keep production entry/admission/streaming; replace only child Session."""
    import requests
    from aq_next.data.analysis_efinance_worker import _efinance_worker_entry

    if stall == "before_ready":
        Path(marker).write_text("startup\n", encoding="utf-8")
        time.sleep(30)

    class Session:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def get(self, url, **kwargs):
            assert url == "https://push2his.eastmoney.com/api/qt/stock/kline/get"
            assert kwargs["allow_redirects"] is False and kwargs["verify"] is True
            assert kwargs["stream"] is True
            assert 0 < kwargs["timeout"].total <= timeout_seconds
            assert set(kwargs["headers"]) == {"User-Agent", "Accept"}
            with Path(marker).open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(kwargs["params"], sort_keys=True) + "\n")
            if stall == "after_ack":
                time.sleep(30)
            market, code = kwargs["params"]["secid"].split(".")
            response = requests.Response()
            response.status_code = status
            response._content = json.dumps({"rc": 0, "data": {
                "code": code, "market": int(market), "name": "controlled",
                "klines": ["2026-10-08,10,11,12,9,23,25300,1,1,1,0.5"],
            }}).encode("utf-8")
            response._content_consumed = True
            return response

    requests.Session = Session
    _efinance_worker_entry(connection, query, timeout_seconds)


def _assert_reaped():
    assert not [child for child in multiprocessing.active_children()
                if child.name == "aq-analysis-efinance"]
    assert not [thread for thread in enumerate_threads()
                if thread.name == "aq-analysis-efinance-ipc"]


def test_ef_worker_preserves_body_query_identity_and_parent_admission(tmp_path):
    marker, admitted, current = tmp_path / "wire.jsonl", [], []

    def before_wire():
        assert not marker.exists()
        admitted.append(True)

    response = fetch_efinance_response_guarded(
        _query(), before_wire=before_wire, check_current=lambda: current.append(True),
        timeout_seconds=10,
        _worker_target=partial(_controlled_efinance_worker, marker=str(marker)),
    )
    assert admitted == [True] and len(current) >= 3
    assert json.loads(marker.read_text()) == _query()
    assert response.status_code == 200 and response.headers == {} and response.url is None
    assert response.json()["data"] == {
        "code": "600519", "market": 1, "name": "controlled",
        "klines": ["2026-10-08,10,11,12,9,23,25300,1,1,1,0.5"],
    }
    _assert_reaped()


def test_ef_worker_ack_denial_never_reaches_http(tmp_path):
    marker, admitted = tmp_path / "wire.jsonl", []

    def deny():
        admitted.append(True)
        raise FreeMarketDataError("CONTROLLED_SOURCE_REVOKED", "controlled denial")

    with pytest.raises(FreeMarketDataError, match="CONTROLLED_SOURCE_REVOKED"):
        fetch_efinance_response_guarded(
            _query(), before_wire=deny, check_current=lambda: None, timeout_seconds=10,
            _worker_target=partial(_controlled_efinance_worker, marker=str(marker)),
        )
    assert admitted == [True] and not marker.exists()
    _assert_reaped()


@pytest.mark.parametrize("stall", ["before_ready", "after_ack"])
def test_ef_worker_deadline_kills_startup_and_blocked_http(tmp_path, stall):
    marker, admitted = tmp_path / "wire.jsonl", []
    started = time.monotonic()
    with pytest.raises(FreeMarketDataError, match="FREE_DATA_OPERATION_TIMEOUT"):
        fetch_efinance_response_guarded(
            _query(), before_wire=lambda: admitted.append(True), check_current=lambda: None,
            timeout_seconds=2,
            _worker_target=partial(_controlled_efinance_worker, marker=str(marker), stall=stall),
        )
    assert time.monotonic() - started < 4
    assert marker.exists(), "the real child must reach its controlled blocking point"
    if stall == "before_ready":
        assert admitted == [] and marker.read_text() == "startup\n"
    else:
        assert admitted == [True] and json.loads(marker.read_text()) == _query()
    _assert_reaped()


def test_ef_worker_current_revocation_interrupts_blocked_http_and_reaps(tmp_path):
    marker, admitted = tmp_path / "wire.jsonl", []

    def current():
        if marker.exists():
            raise FreeMarketDataError("CONTROLLED_SOURCE_REVOKED", "controlled denial")

    started = time.monotonic()
    with pytest.raises(FreeMarketDataError, match="CONTROLLED_SOURCE_REVOKED"):
        fetch_efinance_response_guarded(
            _query(), before_wire=lambda: admitted.append(True), check_current=current,
            timeout_seconds=10,
            _worker_target=partial(_controlled_efinance_worker, marker=str(marker), stall="after_ack"),
        )
    assert time.monotonic() - started < 5
    assert admitted == [True] and json.loads(marker.read_text()) == _query()
    _assert_reaped()
