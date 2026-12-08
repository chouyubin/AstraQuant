"""Offline per-attempt guards, including hidden AKShare calls in a child."""
from contextlib import contextmanager
from functools import partial
import json
from pathlib import Path
import time

import pytest

from aq_next.data.free_market_data import EfinanceAshareProvider, FreeMarketDataError, _verified_https_get
from aq_next.data.analysis_akshare_worker import fetch_akshare_daily_guarded
from test_analysis_efinance_worker import _controlled_efinance_worker


def _response(body, *, status=200):
    import requests
    response = requests.Response()
    response.status_code = status
    response._content = body
    response._content_consumed = True
    response.encoding = "utf-8"
    return response


def _eastmoney_get(url, **kwargs):
    market, code = kwargs["params"]["secid"].split(".")
    return _response(json.dumps({"rc": 0, "data": {
        "code": code, "market": int(market), "name": "controlled",
        "klines": ["2026-10-08,10,11,12,9,23,25300,1,1,1,0.5"],
    }}).encode())


def test_ef_guard_counts_each_security_and_checks_before_each_actual_get(monkeypatch, tmp_path):
    import aq_next.data.analysis_efinance_worker as worker
    requests, sequence = [], []
    marker = tmp_path / "ef-wire.jsonl"
    monkeypatch.setattr(worker, "_efinance_worker_entry", partial(_controlled_efinance_worker, marker=str(marker)))

    @contextmanager
    def guard(identity):
        requests.append(identity)
        sequence.append("begin")
        def before_wire():
            completed = marker.read_text().splitlines() if marker.exists() else []
            assert len(completed) == len(requests) - 1
            sequence.append("dispatch")
        def validate_result():
            completed = marker.read_text().splitlines()
            assert len(completed) == len(requests)
            sequence.append("result")
        before_wire.check_current = lambda: sequence.append("wait")
        before_wire.validate_result = validate_result
        try:
            yield before_wire
        finally:
            sequence.append("end")

    provider = EfinanceAshareProvider(attempt_guard=guard)
    rows = provider.fetch_daily(("600519.SH", "000001.SZ"), begin="20261008", end="20261008")
    assert [item for item in sequence if item != "wait"] == ["begin", "dispatch", "result", "end"] * 2
    assert sequence[1] == "wait"
    assert [json.loads(line)["secid"] for line in marker.read_text().splitlines()] == ["1.600519", "0.000001"]
    assert {item["instrument_id"] for item in requests} == {"CN.SH.600519", "CN.SZ.000001"}
    assert all(item["begin"] == "2026-10-08" and item["price_basis"] == "RAW" for item in requests)
    assert all(set(item) == {"provider_id", "provider_contract_id", "domain", "instrument_id", "price_basis", "begin", "end", "operation"} for item in requests)
    assert len(rows) == 2 and all(row.source_response is not None for row in rows)


def test_ef_redirect_is_one_failed_attempt_and_default_transport_forbids_following(monkeypatch, tmp_path):
    import requests
    import aq_next.data.analysis_efinance_worker as worker
    calls, failures = [], []

    class Session:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def get(self, url, **kwargs):
            calls.append(kwargs)
            return _response(b"", status=302)

    monkeypatch.setattr(requests, "Session", Session)
    _verified_https_get("https://controlled.invalid", allow_redirects=True)
    assert calls[0]["allow_redirects"] is False
    marker = tmp_path / "ef-wire.jsonl"
    monkeypatch.setattr(worker, "_efinance_worker_entry", partial(_controlled_efinance_worker, marker=str(marker), status=302))

    @contextmanager
    def guard(identity):
        try:
            yield lambda: None
        except Exception as exc:
            failures.append(getattr(exc, "code", None))
            raise

    provider = EfinanceAshareProvider(attempt_guard=guard)
    with pytest.raises(FreeMarketDataError):
        provider.fetch_daily(("600519.SH",), begin="20261008", end="20261008")
    assert len(calls) == 1
    assert len(marker.read_text().splitlines()) == 1
    assert failures == ["FREE_DATA_UPSTREAM_REDIRECT"]


def _controlled_akshare_worker(connection, request, *, marker):
    """Use actual pinned AKShare parsing, replacing only child HTTP transport."""
    import aq_next.data.analysis_akshare_worker as worker
    original = worker._AttemptRequests

    class Session:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def request(self, method, url, **kwargs):
            assert method == "GET" and kwargs["allow_redirects"] is False
            assert kwargs["verify"] is True and 0 < kwargs["timeout"] <= 5
            with Path(marker).open("a", encoding="utf-8") as stream:
                stream.write("transport\n")
            if "push2his.eastmoney.com" in url:
                market, code = kwargs["params"]["secid"].split(".")
                return _response(json.dumps({"rc": 0, "data": {
                    "code": code, "market": int(market), "name": "controlled",
                    "klines": ["2026-10-08,10,11,12,9,23,25300,1,1,1,0.5"],
                }}).encode())
            if "weekTrends" in url:
                return _response(b'trend_qfq={"data":[["2026-01-01",1]]}')
            parts = kwargs["params"]["param"].split(",")
            payload = {"data": {parts[0]: {"day": [["2026-10-08", "10", "11", "12", "9", "23", "unused", "0.5", "2.53"]]}}}
            return _response(("kline=" + json.dumps(payload)).encode())

    worker._AttemptRequests = lambda pipe, scope: original(pipe, scope, session_factory=Session)
    worker._worker_entry(connection, request)


def test_akshare_hidden_discovery_and_daily_attempt_each_require_parent_ack(tmp_path):
    attempts, exits = [], []

    @contextmanager
    def guard(identity):
        attempts.append(identity)
        yield lambda: None
        exits.append(identity["attempt"])

    marker = tmp_path / "transport.txt"
    rows = fetch_akshare_daily_guarded(
        ("600519.SH",), begin="2026-10-08", end="2026-10-08", adjusted=False,
        attempt_guard=guard, timeout_seconds=20,
        _worker_target=partial(_controlled_akshare_worker, marker=str(marker)),
    )
    assert marker.read_text().splitlines() == ["transport", "transport"]
    assert [item["endpoint_role"] for item in attempts] == ["TENCENT_START_DATE", "TENCENT_DAILY"]
    assert [item["price_basis"] for item in attempts] == ["RESEARCH_ADJUSTED", "RAW"]
    assert attempts[0]["wire_begin"] is None
    assert attempts[1]["wire_begin"] == "2026-01-01" and attempts[1]["wire_end"] == "2027-12-31"
    assert exits == [1, 2]
    assert rows[0].volume == 2300 and rows[0].source_row_json is not None


def test_akshare_eastmoney_pinned_sdk_worker_requires_ack_and_preserves_raw_row(tmp_path):
    attempts, closed, checks = [], [], []

    @contextmanager
    def guard(identity):
        attempts.append(identity)
        yield lambda: checks.append(identity["attempt"])
        closed.append(identity["attempt"])

    marker = tmp_path / "transport.txt"
    rows = fetch_akshare_daily_guarded(
        ("920001.BJ",), begin="2026-10-08", end="2026-10-08", adjusted=False,
        attempt_guard=guard, timeout_seconds=20,
        _worker_target=partial(_controlled_akshare_worker, marker=str(marker)),
    )
    assert marker.read_text().splitlines() == ["transport"]
    assert len(attempts) == 1 and closed == [1] and checks
    attempt = attempts[0]
    assert attempt["endpoint_role"] == "EASTMONEY_DAILY"
    assert attempt["provider_contract_id"] == "akshare-stock-zh-a-hist-eastmoney-daily@1.18.95"
    assert attempt["instrument_id"] == "CN.BJ.920001" and attempt["price_basis"] == "RAW"
    assert attempt["wire_begin"] == attempt["wire_end"] == "2026-10-08"
    quote, = rows
    assert quote.provider_contract_id == attempt["provider_contract_id"]
    assert quote.upstream == "EASTMONEY" and quote.adjustment == "RAW_AKSHARE_EM"
    retained = json.loads(quote.source_row_json)
    assert retained["股票代码"] == "920001" and retained["日期"] == "2026-10-08"
    assert retained["成交量"] == 23 and quote.volume == 2300
    assert retained["收盘"] == 11 and str(quote.close) == "11"
    assert quote.source_response is not None and len(quote.raw_row_sha256) == 64
    assert quote.source_response.instrument_id == "CN.BJ.920001"
    assert quote.source_response.price_basis == "RAW"
    assert json.loads(quote.source_response.body)["data"]["code"] == "920001"


def test_akshare_parent_revocation_after_first_attempt_prevents_second_wire_send(tmp_path):
    admitted, closed = [], []
    revoked = False

    @contextmanager
    def guard(identity):
        nonlocal revoked
        admitted.append(identity["attempt"])

        def current():
            if revoked:
                raise FreeMarketDataError("CONTROLLED_SOURCE_REVOKED", "controlled denial")

        try:
            yield current
        finally:
            closed.append(identity["attempt"])
            revoked = True

    marker = tmp_path / "transport.txt"
    with pytest.raises(FreeMarketDataError, match="CONTROLLED_SOURCE_REVOKED"):
        fetch_akshare_daily_guarded(
            ("600519.SH",), begin="2026-10-08", end="2026-10-08", adjusted=False,
            attempt_guard=guard, timeout_seconds=20,
            _worker_target=partial(_controlled_akshare_worker, marker=str(marker)),
        )
    assert admitted == [1, 2] and closed == [1, 2]
    assert marker.read_text().splitlines() == ["transport"]


def _stalled_akshare_worker(connection, request):
    from aq_next.data.analysis_akshare_worker import _receive, _send
    _send(connection, ("BEGIN", {"operation": "CONTROLLED_STALL"}))
    assert _receive(connection) == "BEGIN_ACK"
    time.sleep(30)


def test_akshare_total_deadline_aborts_inflight_guard_and_reaps_worker():
    failures = []

    @contextmanager
    def guard(identity):
        try:
            yield lambda: None
        except FreeMarketDataError as exc:
            failures.append(exc.code)
            raise

    started = time.monotonic()
    with pytest.raises(FreeMarketDataError, match="FREE_DATA_OPERATION_TIMEOUT"):
        fetch_akshare_daily_guarded(
            ("600519.SH",), begin="2026-10-08", end="2026-10-08", adjusted=False,
            attempt_guard=guard, timeout_seconds=2, _worker_target=_stalled_akshare_worker,
        )
    assert time.monotonic() - started < 6
    assert failures == ["FREE_DATA_ATTEMPT_ABORTED"]


@pytest.mark.parametrize("failure", ["size", "deadline"])
def test_ef_default_transport_bounds_stream_and_closes_on_size_or_deadline(monkeypatch, failure):
    import requests
    import aq_next.data.free_market_data as market

    elapsed = [0.0]
    closed, options, reads = [], [], []

    class StreamResponse:
        headers = {}

        @property
        def content(self):
            raise AssertionError("unbounded response.content must not be read")

        def iter_content(self, chunk_size):
            assert chunk_size == 65536
            if failure == "deadline":
                elapsed[0] = 11.0
                reads.append(1)
                yield b"late"
            else:
                for index in range(35):
                    reads.append(index)
                    yield b"x" * chunk_size

        def close(self):
            closed.append("response")

    class Session:
        def __enter__(self): return self
        def __exit__(self, *args): closed.append("session")
        def get(self, url, **kwargs):
            options.append(kwargs)
            return StreamResponse()

    monkeypatch.setattr(requests, "Session", Session)
    monkeypatch.setattr(market, "_monotonic", lambda: elapsed[0])
    expected = "FREE_DATA_RESPONSE_TOO_LARGE" if failure == "size" else "FREE_DATA_OPERATION_TIMEOUT"
    with pytest.raises(FreeMarketDataError, match=expected):
        market._verified_https_get("https://controlled.invalid", timeout=10)
    assert closed == ["response", "session"]
    assert options[0]["stream"] is True and options[0]["allow_redirects"] is False
    assert options[0]["verify"] is True
    assert options[0]["timeout"].total == 10
    assert len(reads) == (33 if failure == "size" else 1)
