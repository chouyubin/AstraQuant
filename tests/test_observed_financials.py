from __future__ import annotations

from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import multiprocessing
import threading
import time

import pytest

from aq_next.data.observed_financials import (
    ENDPOINT,
    MAX_RESPONSE_BYTES,
    FinancialDataError,
    FinancialHttpResponse,
    ObservedFinancials,
    RequestsFinancialTransport,
    SHANGHAI,
    _perform_financial_http_request,
    _run_bounded_financial_request,
    financial_failure_status_records,
)


def _at(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=SHANGHAI)


class _Clock:
    def __init__(self, *values: datetime) -> None:
        self.values = list(values)
        self.last = values[-1]
        self.calls = 0

    def __call__(self) -> datetime:
        self.calls += 1
        if self.values:
            self.last = self.values.pop(0)
        return self.last


class _Transport:
    def __init__(self, *responses: FinancialHttpResponse) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, url: str, params, *, deadline_monotonic: float) -> FinancialHttpResponse:
        self.calls.append((url, dict(params)))
        if not self.responses:
            raise AssertionError("unexpected upstream request")
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _row(**overrides):
    row = {
        "SECUCODE": "600000.SH",
        "SECURITY_CODE": "600000",
        "SECURITY_NAME_ABBR": "浦发银行",
        "ORG_CODE": "10002252",
        "REPORT_DATE": "2026-06-30 00:00:00",
        "NOTICE_DATE": "2026-08-28 00:00:00",
        "UPDATE_DATE": "2026-08-28 00:00:00",
        "REPORT_TYPE": "中报",
        "TOTALOPERATEREVE": 93_777_000_000,
        "PARENTNETPROFIT": 30_951_000_000,
        "EPSJB": 0.89,
        "ROEJQ": 3.96,
        "XSMLL": None,
        "ZCFZL": 91.9206504728,
    }
    row.update(overrides)
    return row


def _response(
    rows=None, *, success=True, code=0, status=200, headers=None, raw: bytes | None = None
) -> FinancialHttpResponse:
    if raw is None:
        raw = json.dumps(
            {
                "success": success,
                "code": code,
                "message": "ok",
                "result": {"data": [_row()] if rows is None else rows},
            },
            ensure_ascii=False,
        ).encode("utf-8")
    return FinancialHttpResponse(status, headers or {}, raw, ENDPOINT)


def _codes(batch) -> set[str]:
    return {issue.code for issue in batch.issues}


def test_realtime_fetch_is_snapshot_compatible_and_captures_provenance() -> None:
    before = _at("2026-09-22T10:00:00")
    observed = _at("2026-09-22T10:05:00")
    cutoff = _at("2026-09-22T10:06:00")
    clock = _Clock(before, observed, cutoff)
    transport = _Transport(_response())

    batch = ObservedFinancials(clock=clock, transport=transport).fetch(("600000.SH",))

    assert batch.knowledge_cutoff == cutoff
    assert batch.latest_observed_at == observed
    assert batch.financials == ({
        "instrument_id": "CN.SH.600000",
        "period_end": "2026-06-30",
        "published_at": "2026-08-28T23:59:59.999999+08:00",
        "available_at": observed.isoformat(),
        "fields": {
            "basic_eps": "0.89",
            "debt_to_assets_pct": "91.9206504728",
            "net_profit": "30951000000",
            "revenue": "93777000000",
            "weighted_roe_pct": "3.96",
        },
    },)
    provenance = batch.provenance_records[0]
    assert provenance["provider_id"] == "eastmoney-f10-main-financials@public-v1"
    assert provenance["endpoint"] == ENDPOINT
    assert provenance["published_precision"] == "DAY_CONSERVATIVE_END_OF_DAY"
    assert provenance["first_observed_at"] == observed.isoformat()
    assert provenance["observed_at"] == observed.isoformat()
    assert len(provenance["raw_sha256"]) == 64
    assert len(provenance["row_sha256"]) == 64
    assert provenance["research_input_only"] is True
    assert provenance["paper_confirmation"] is False
    assert transport.calls[0][1]["filter"] == '(SECUCODE="600000.SH")'
    assert transport.calls[0][1]["ps"] == "16"


def test_day_only_notice_is_not_invented_as_midnight_publication() -> None:
    clock = _Clock(
        _at("2026-08-28T12:00:00"),
        _at("2026-08-28T12:01:00"),
        _at("2026-08-28T12:02:00"),
    )
    batch = ObservedFinancials(clock=clock, transport=_Transport(_response())).fetch(
        ("600000.SH",)
    )

    assert batch.records == ()
    assert "FINANCIAL_FUTURE_ROW" in _codes(batch)
    assert "FINANCIALS_MISSING" in _codes(batch)


def test_slow_response_uses_post_response_clock_and_explicit_cutoff_excludes_it() -> None:
    cutoff = _at("2026-09-22T10:00:00")
    observed = _at("2026-09-22T10:05:00")
    clock = _Clock(cutoff, observed, _at("2026-09-22T10:06:00"))
    transport = _Transport(_response())
    provider = ObservedFinancials(clock=clock, transport=transport)

    first = provider.fetch(("600000.SH",), knowledge_cutoff=cutoff)
    assert first.records == ()
    assert "FINANCIAL_PIT_UNOBSERVED" in _codes(first)

    second = provider.fetch(
        ("600000.SH",), knowledge_cutoff=_at("2026-09-22T10:06:00")
    )
    assert second.records[0].available_at == observed
    assert len(transport.calls) == 1


def test_revision_cache_serves_only_the_version_observed_by_each_cutoff() -> None:
    day1_check = _at("2026-09-22T10:00:00")
    day1_seen = _at("2026-09-22T10:01:00")
    day2_check = _at("2026-09-23T10:00:00")
    day2_seen = _at("2026-09-23T10:01:00")
    clock = _Clock(day1_check, day1_seen, day2_check, day2_seen, day2_seen, day2_seen)
    old = _response([_row(PARENTNETPROFIT=100)])
    revised = _response([_row(PARENTNETPROFIT=200, UPDATE_DATE="2026-09-22 00:00:00")])
    transport = _Transport(old, revised)
    provider = ObservedFinancials(clock=clock, transport=transport)

    first = provider.fetch(
        ("600000.SH",), knowledge_cutoff=_at("2026-09-22T10:02:00")
    )
    second = provider.fetch(
        ("600000.SH",), knowledge_cutoff=_at("2026-09-23T23:59:59.999999"), refresh=True
    )
    historical = provider.fetch(
        ("600000.SH",), knowledge_cutoff=_at("2026-09-22T10:02:00")
    )
    current = provider.fetch(
        ("600000.SH",), knowledge_cutoff=_at("2026-09-23T23:59:59.999999")
    )

    assert dict(first.records[0].fields)["net_profit"] == "100"
    assert dict(second.records[0].fields)["net_profit"] == "200"
    assert dict(historical.records[0].fields)["net_profit"] == "100"
    assert dict(current.records[0].fields)["net_profit"] == "200"
    assert second.provenance[0].first_observed_at == day2_seen
    assert first.provenance[0].row_sha256 != second.provenance[0].row_sha256
    assert len(transport.calls) == 2


@pytest.mark.parametrize(
    ("response", "code"),
    [
        (_response(status=302, headers={"Location": "https://elsewhere.invalid"}), "FINANCIAL_REDIRECT_REJECTED"),
        (_response(success=False, code=500), "FINANCIAL_BUSINESS_REJECTED"),
        (_response([_row(SECUCODE="000001.SZ", SECURITY_CODE="000001")]), "FINANCIAL_SECURITY_MISMATCH"),
        (_response([_row(), _row()]), "FINANCIAL_DUPLICATE_REPORT"),
        (_response(raw=b""), "FINANCIAL_EMPTY_RESPONSE"),
        (_response(raw=b"{"), "FINANCIAL_JSON_INVALID"),
    ],
)
def test_bad_transport_or_payload_fails_closed(response, code: str) -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T10:01:00"),
        _at("2026-09-22T10:02:00"),
    )
    batch = ObservedFinancials(clock=clock, transport=_Transport(response)).fetch(
        ("600000.SH",)
    )
    assert batch.records == ()
    assert code in _codes(batch)


def test_oversized_response_fails_closed() -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T10:01:00"),
        _at("2026-09-22T10:02:00"),
    )
    huge = FinancialHttpResponse(200, {}, b"x" * (MAX_RESPONSE_BYTES + 1), ENDPOINT)
    batch = ObservedFinancials(clock=clock, transport=_Transport(huge)).fetch(("600000.SH",))

    assert batch.records == ()
    assert "FINANCIAL_RESPONSE_TOO_LARGE" in _codes(batch)


def test_row_limit_fails_closed() -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T10:01:00"),
        _at("2026-09-22T10:02:00"),
    )
    rows = [
        _row(REPORT_DATE=f"{year}-12-31 00:00:00", NOTICE_DATE=f"{year + 1}-01-31 00:00:00", UPDATE_DATE=f"{year + 1}-01-31 00:00:00")
        for year in range(2000, 2017)
    ]
    batch = ObservedFinancials(
        clock=clock, transport=_Transport(_response(rows))
    ).fetch(("600000.SH",))

    assert batch.records == ()
    assert "FINANCIAL_ROW_LIMIT" in _codes(batch)


def test_changed_final_url_is_treated_as_redirect() -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T10:01:00"),
        _at("2026-09-22T10:02:00"),
    )
    original = _response()
    changed = FinancialHttpResponse(
        original.status_code, original.headers, original.body,
        "https://example.invalid/financials",
    )
    batch = ObservedFinancials(
        clock=clock, transport=_Transport(changed)
    ).fetch(("600000.SH",))

    assert batch.records == ()
    assert "FINANCIAL_REDIRECT_REJECTED" in _codes(batch)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), "NaN", "Infinity", "1e25"])
def test_nonfinite_or_out_of_domain_decimal_fails_closed(value) -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T10:01:00"),
        _at("2026-09-22T10:02:00"),
    )
    batch = ObservedFinancials(
        clock=clock,
        transport=_Transport(_response([_row(EPSJB=value)])),
    ).fetch(("600000.SH",))

    assert batch.records == ()
    assert {"FINANCIAL_JSON_INVALID", "FINANCIAL_VALUE_INVALID", "FINANCIAL_NUMERIC_LIMIT"} & _codes(batch)


def test_future_report_and_future_update_remain_missing() -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T10:01:00"),
        _at("2026-09-22T10:02:00"),
    )
    response = _response([
        _row(REPORT_DATE="2026-12-31 00:00:00"),
        _row(REPORT_DATE="2026-03-31 00:00:00", UPDATE_DATE="2026-09-23 00:00:00"),
    ])
    batch = ObservedFinancials(clock=clock, transport=_Transport(response)).fetch(("600000.SH",))

    assert batch.records == ()
    assert "FINANCIAL_FUTURE_ROW" in _codes(batch)


def test_scope_validation_happens_before_any_network_request() -> None:
    transport = _Transport()
    provider = ObservedFinancials(
        clock=_Clock(_at("2026-09-22T10:00:00")), transport=transport
    )

    with pytest.raises(FinancialDataError, match="FINANCIAL_SYMBOL_INVALID"):
        provider.fetch(("600000.SZ",))
    with pytest.raises(FinancialDataError, match="FINANCIAL_SCOPE_INVALID"):
        provider.fetch(("600000.SH", "600000.SH"))
    assert transport.calls == []


def test_worker_request_enables_tls_disables_redirects_and_bounds_body(monkeypatch) -> None:
    import requests

    calls = []

    class Response:
        status_code = 200
        headers = {"Content-Length": "2"}
        url = ENDPOINT + "?ok=1"

        def iter_content(self, chunk_size):
            assert chunk_size == 65_536
            yield b"{}"

        def close(self):
            return None

    class Session:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            calls.append((url, kwargs))
            return Response()

    monkeypatch.setattr(requests, "Session", Session)

    response = _perform_financial_http_request(ENDPOINT, {"p": "1"}, 1.0)

    assert response.body == b"{}"
    assert calls[0][1]["verify"] is True
    assert calls[0][1]["allow_redirects"] is False
    assert calls[0][1]["stream"] is True
    timeout = calls[0][1]["timeout"]
    assert 0 < timeout.connect_timeout <= 3.05
    assert 0 < timeout.read_timeout <= 8.0
    assert 0 < timeout.total <= 1.0


def test_worker_request_rejects_declared_oversize_without_reading(monkeypatch) -> None:
    import requests

    class Response:
        status_code = 200
        headers = {"Content-Length": str(MAX_RESPONSE_BYTES + 1)}
        url = ENDPOINT

        def iter_content(self, _chunk_size):
            raise AssertionError("oversized body must not be read")

        def close(self):
            return None

    class Session:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, _url, **_kwargs):
            return Response()

    monkeypatch.setattr(requests, "Session", Session)

    with pytest.raises(FinancialDataError, match="FINANCIAL_RESPONSE_TOO_LARGE"):
        _perform_financial_http_request(ENDPOINT, {}, 1.0)


def test_clock_regression_after_response_discards_the_new_observation() -> None:
    clock = _Clock(
        _at("2026-09-22T10:00:00"),
        _at("2026-09-22T09:59:59"),
        _at("2026-09-22T10:00:01"),
    )
    batch = ObservedFinancials(clock=clock, transport=_Transport(_response())).fetch(
        ("600000.SH",)
    )

    assert batch.records == ()
    assert "FINANCIAL_CLOCK_REGRESSION" in _codes(batch)
    assert batch.latest_observed_at is None


def test_all_symbols_share_one_round_deadline_and_late_symbol_fails_closed() -> None:
    class Monotonic:
        value = 0.0

        def __call__(self):
            return self.value

    monotonic = Monotonic()
    deadlines = []

    def transport(_url, params, *, deadline_monotonic):
        deadlines.append(deadline_monotonic)
        monotonic.value += 7.0
        symbol = "600000.SH" if "600000.SH" in params["filter"] else "000001.SZ"
        code = symbol[:6]
        return _response([_row(SECUCODE=symbol, SECURITY_CODE=code)])

    now = _at("2026-09-22T10:00:00")
    batch = ObservedFinancials(
        clock=lambda: now,
        transport=transport,
        monotonic=monotonic,
    ).fetch(("600000.SH", "000001.SZ"))

    assert deadlines == [12.0, 12.0]
    assert {item.instrument_id for item in batch.records} == {"CN.SH.600000"}
    statuses = {item.symbol: item for item in batch.fetch_statuses}
    assert statuses["600000.SH"].cache_status == "REFRESHED"
    assert statuses["000001.SZ"].cache_status == "REFRESH_FAILED"
    assert statuses["000001.SZ"].failure_code == "FINANCIAL_DEADLINE_EXCEEDED"


def _slow_http_server(mode: str):
    request_started = threading.Event()
    body_started = threading.Event()
    stop = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, _format, *_args):
            return None

        def do_GET(self):
            request_started.set()
            if mode == "headers":
                stop.wait(10.0)
                return
            if mode == "fast":
                body = b"{}"
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
                body_started.set()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", "100000")
            self.end_headers()
            try:
                while not stop.wait(0.02):
                    self.wfile.write(b"x")
                    self.wfile.flush()
                    body_started.set()
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, stop, request_started, body_started


def test_spawn_worker_returns_bounded_response_and_reaps_process() -> None:
    before_children = {child.pid for child in multiprocessing.active_children()}
    server, server_thread, stop, request_started, body_started = _slow_http_server("fast")
    try:
        response = _run_bounded_financial_request(
            f"http://127.0.0.1:{server.server_port}/financials",
            {"p": "1"},
            deadline_monotonic=time.monotonic() + 3.0,
        )
        assert response.status_code == 200
        assert response.body == b"{}"
        assert request_started.is_set() and body_started.is_set()
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
        server_thread.join(1.0)
    after_children = {child.pid for child in multiprocessing.active_children()}
    assert after_children <= before_children


@pytest.mark.parametrize("mode", ["headers", "body"])
def test_spawn_worker_enforces_wall_deadline_for_real_slow_http(mode: str) -> None:
    before_children = {child.pid for child in multiprocessing.active_children()}
    server, server_thread, stop, request_started, body_started = _slow_http_server(mode)
    started_at = time.monotonic()
    try:
        with pytest.raises(FinancialDataError, match="FINANCIAL_DEADLINE_EXCEEDED"):
            _run_bounded_financial_request(
                f"http://127.0.0.1:{server.server_port}/financials",
                {},
                deadline_monotonic=time.monotonic() + 1.5,
            )
        elapsed = time.monotonic() - started_at
        assert request_started.is_set()
        if mode == "body":
            assert body_started.is_set()
        assert 0.8 <= elapsed < 2.1
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
        server_thread.join(1.0)
    after_children = {child.pid for child in multiprocessing.active_children()}
    assert after_children <= before_children


def test_transport_latches_failed_worker_reaping(monkeypatch) -> None:
    import aq_next.data.observed_financials as module

    calls = 0

    def unsafe(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        raise FinancialDataError("FINANCIAL_WORKER_TERMINATION_FAILED")

    monkeypatch.setattr(module, "_run_bounded_financial_request", unsafe)
    transport = RequestsFinancialTransport()
    deadline = time.monotonic() + 1.0
    with pytest.raises(FinancialDataError, match="FINANCIAL_WORKER_TERMINATION_FAILED"):
        transport(ENDPOINT, {}, deadline_monotonic=deadline)
    with pytest.raises(FinancialDataError, match="FINANCIAL_WORKER_LIFECYCLE_UNSAFE"):
        transport(ENDPOINT, {}, deadline_monotonic=deadline)
    assert calls == 1


def test_refresh_failure_does_not_fall_back_to_old_cache() -> None:
    now = _at("2026-09-22T10:00:00")
    transport = _Transport(
        _response(), FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE")
    )
    provider = ObservedFinancials(
        clock=lambda: now, transport=transport, cache_ttl=timedelta(0)
    )
    first = provider.fetch(("600000.SH",))
    second = provider.fetch(("600000.SH",))

    assert first.records
    assert second.records == ()
    status = second.fetch_statuses[0]
    assert status.cache_status == "REFRESH_FAILED"
    assert status.failure_code == "FINANCIAL_UPSTREAM_UNAVAILABLE"
    assert status.last_success_at == first.latest_observed_at
    assert status.available_record_count == 0
    assert second.fetch_status_records[0]["stale_fallback_policy"] == "FAIL_CLOSED"


def test_default_ttl_keeps_retrying_after_refresh_failure_until_success() -> None:
    now = _at("2026-09-22T10:00:00")
    transport = _Transport(
        _response(),
        FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE"),
        FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE"),
        _response(),
    )
    provider = ObservedFinancials(clock=lambda: now, transport=transport)

    first = provider.fetch(("600000.SH",))
    forced_failure = provider.fetch(("600000.SH",), refresh=True)
    ordinary_failure = provider.fetch(("600000.SH",))
    recovered = provider.fetch(("600000.SH",))

    assert len(transport.calls) == 4
    assert first.records and first.fetch_statuses[0].cache_status == "REFRESHED"
    for batch in (forced_failure, ordinary_failure):
        assert batch.records == ()
        assert batch.fetch_statuses[0].cache_status == "REFRESH_FAILED"
        assert batch.fetch_statuses[0].failure_code == "FINANCIAL_UPSTREAM_UNAVAILABLE"
        assert batch.fetch_statuses[0].available_record_count == 0
        assert "FINANCIAL_UPSTREAM_UNAVAILABLE" in _codes(batch)
        assert "FINANCIALS_MISSING" in _codes(batch)
    assert recovered.records
    assert recovered.fetch_statuses[0].cache_status == "REFRESHED"
    assert recovered.fetch_statuses[0].failure_code is None


@pytest.mark.parametrize(
    "raw",
    [
        (b"[" * 70) + b"0" + (b"]" * 70),
        json.dumps({"success": True, "code": 0, "result": {"data": []},
                    "wide": {f"k{i}": i for i in range(257)}}).encode(),
        json.dumps({"success": True, "code": 0, "result": {"data": []},
                    "large": "x" * 8193}).encode(),
    ],
)
def test_excessive_json_shape_has_stable_failure(raw: bytes) -> None:
    now = _at("2026-09-22T10:00:00")
    batch = ObservedFinancials(
        clock=lambda: now, transport=_Transport(_response(raw=raw))
    ).fetch(("600000.SH",))
    assert batch.records == ()
    assert {"FINANCIAL_JSON_COMPLEXITY", "FINANCIAL_JSON_INVALID"} & _codes(batch)


def test_fetch_status_reports_cache_hit_ttl_and_bounded_observation_pruning() -> None:
    now = _at("2026-09-22T10:00:00")
    transport = _Transport(*(_response() for _ in range(17)))
    provider = ObservedFinancials(clock=lambda: now, transport=transport)
    first = provider.fetch(("600000.SH",))
    cached = provider.fetch(("600000.SH",))
    for _ in range(16):
        last = provider.fetch(("600000.SH",), refresh=True)

    assert first.fetch_statuses[0].cache_status == "REFRESHED"
    assert cached.fetch_statuses[0].cache_status == "CACHE_HIT"
    status = last.fetch_status_records[0]
    assert status["cache_ttl_seconds"] == 900
    assert status["observations_retained"] == 16
    assert status["observations_pruned"] == 1
    assert status["max_observations_per_symbol"] == 16
    assert status["pit_history_scope"] == "PROCESS_MEMORY_ONLY"


def test_provider_wide_failure_status_is_strict_and_uses_only_safe_cache_time() -> None:
    observed = _at("2026-09-22T10:00:00")
    provider = ObservedFinancials(
        clock=lambda: observed,
        transport=_Transport(_response()),
        cache_ttl=timedelta(minutes=7),
    )
    assert provider.fetch(("600000.SH",)).records

    safe = financial_failure_status_records(
        provider,
        ("600000.SH",),
        failure_code="FINANCIAL_CLOCK_REGRESSION",
        attempted_at=_at("2026-09-22T10:01:00"),
    )[0]
    assert safe["cache_status"] == "REFRESH_FAILED"
    assert safe["last_success_at"] == observed.isoformat()
    assert safe["last_attempt_at"] == _at("2026-09-22T10:01:00").isoformat()
    assert safe["cache_ttl_seconds"] == 420
    assert safe["observations_retained"] == 1
    assert safe["available_record_count"] == 0

    regressed = financial_failure_status_records(
        provider,
        ("600000.SH",),
        failure_code="FINANCIAL_CLOCK_REGRESSION",
        attempted_at=_at("2026-09-22T09:59:00"),
    )[0]
    assert regressed["last_success_at"] is None
    assert regressed["observations_retained"] == 0


def test_unknown_provider_failure_status_makes_no_cache_claims() -> None:
    attempted = _at("2026-09-22T10:00:00")
    statuses = financial_failure_status_records(
        object(),
        ("600000.SH", "000001.SZ"),
        failure_code="FINANCIAL_CLOCK_REGRESSION",
        attempted_at=attempted,
    )
    assert {item["symbol"] for item in statuses} == {"600000.SH", "000001.SZ"}
    assert all(item["last_success_at"] is None for item in statuses)
    assert all(item["last_attempt_at"] == attempted.isoformat() for item in statuses)
    assert all(item["cache_ttl_seconds"] == 0 for item in statuses)
    assert all(item["observations_retained"] == 0 for item in statuses)
    assert all(item["failure_code"] == "FINANCIAL_CLOCK_REGRESSION" for item in statuses)
