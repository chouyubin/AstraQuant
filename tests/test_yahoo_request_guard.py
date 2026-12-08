from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any
import json

import pandas as pd
import pytest

from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data import yahoo_free_market_data as yahoo


_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/600000.SS"


@dataclass
class _Response:
    status_code: int = 200
    headers: dict[str, str] | None = None
    text: str = ""
    payload: Any = None
    url: str | None = None

    def __post_init__(self):
        if self.headers is None:
            self.headers = {"content-type": "application/json"}

    def json(self):
        if isinstance(self.payload, BaseException):
            raise self.payload
        return self.payload if self.payload is not None else {"chart": {"result": [], "error": None}}


class _Session:
    def __init__(self, outcomes=()):
        self.outcomes = list(outcomes)
        self.calls = []
        self.retry = SimpleNamespace(count=5)
        self.closed = False

    def request(self, method, url, *args, **kwargs):
        self.calls.append((method, url, kwargs))
        outcome = self.outcomes.pop(0) if self.outcomes else _Response()
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self.request("POST", url, **kwargs)

    def close(self):
        self.closed = True


def _guard(session, *, tickers=("600000.SS",), timeout=10.0, operation_timeout=60.0, monotonic=lambda: 10.0):
    delays = []
    trace = yahoo._install_yahoo_request_guard(
        session,
        allowed_tickers=tickers,
        timeout_seconds=timeout,
        operation_timeout_seconds=operation_timeout,
        pace=lambda: None,
        sleep=delays.append,
        monotonic=monotonic,
    )
    return trace, delays


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        (429, "FREE_DATA_UPSTREAM_RATE_LIMITED"),
        (401, "FREE_DATA_UPSTREAM_ACCESS_DENIED"),
        (403, "FREE_DATA_UPSTREAM_ACCESS_DENIED"),
        (451, "FREE_DATA_UPSTREAM_REGION_DENIED"),
    ],
)
def test_rate_access_and_region_refusals_stop_before_any_fallback(status, expected_code):
    session = _Session([_Response(status_code=status)])
    trace, _delays = _guard(session)

    with pytest.raises(yahoo._YahooRequestAbort) as failure:
        session.get(_CHART_URL)
    assert failure.value.failure.code == expected_code

    with pytest.raises(yahoo._YahooRequestAbort):
        session.get("https://fc.yahoo.com/")
    assert len(session.calls) == 1
    summary = trace.summary()
    assert summary["transport_call_count"] == 1
    assert summary["http_status_counts"] == {str(status): 1}


def test_consent_host_and_non_get_are_blocked_before_transport():
    session = _Session()
    trace, _delays = _guard(session)
    with pytest.raises(yahoo._YahooRequestAbort):
        session.get("https://consent.yahoo.com/consent")
    assert session.calls == []
    assert trace.summary()["blocked_actions"][0]["code"] == "FREE_DATA_CONSENT_REQUIRED"

    post_session = _Session()
    post_trace, _delays = _guard(post_session)
    with pytest.raises(yahoo._YahooRequestAbort):
        post_session.post(_CHART_URL)
    assert post_session.calls == []
    assert post_trace.summary()["blocked_actions"][0]["code"] == "FREE_DATA_UPSTREAM_METHOD_REJECTED"


def test_redirect_is_not_followed_and_consent_redirect_stops_source():
    session = _Session([
        _Response(status_code=302, headers={"Location": "https://consent.yahoo.com/consent"}),
    ])
    trace, _delays = _guard(session)

    with pytest.raises(yahoo._YahooRequestAbort) as failure:
        session.get("https://fc.yahoo.com/")

    assert failure.value.failure.code == "FREE_DATA_CONSENT_REQUIRED"
    assert len(session.calls) == 1
    assert session.calls[0][2]["allow_redirects"] is False
    assert trace.summary()["request_events"][0]["outcome"] == "redirect_blocked"


def test_anonymous_cookie_bootstrap_404_and_crumb_are_ordinary_allowed_requests():
    session = _Session([
        _Response(status_code=404),
        _Response(status_code=200, text="crumb-value"),
    ])
    trace, _delays = _guard(session)

    session.get("https://fc.yahoo.com/")
    session.get("https://query1.finance.yahoo.com/v1/test/getcrumb")

    assert trace.summary()["transport_call_count"] == 2
    assert trace.summary()["http_status_counts"] == {"404": 1, "200": 1}
    assert trace.failure is None


def test_one_transient_get_retry_is_bounded_and_sdk_retries_are_disabled():
    session = _Session([TimeoutError("private transport detail"), _Response()])
    yahoo._disable_session_retries(session)
    trace, delays = _guard(session)

    session.get(_CHART_URL)

    assert session.retry.count == 0
    assert len(session.calls) == 2
    assert trace.summary()["transient_retry_count"] == 1
    assert delays == [yahoo._YAHOO_TRANSIENT_BACKOFF_SECONDS]


def test_second_transient_transport_failure_stops_without_a_third_attempt():
    session = _Session([TimeoutError(), TimeoutError(), _Response()])
    trace, _delays = _guard(session)

    with pytest.raises(yahoo._YahooRequestAbort) as failure:
        session.get(_CHART_URL)

    assert failure.value.failure.code == "FREE_DATA_UPSTREAM_UNAVAILABLE"
    assert len(session.calls) == 2
    assert trace.summary()["transient_retry_count"] == 1


def test_html_challenge_and_chart_error_payloads_fail_closed():
    challenge = _Session([
        _Response(headers={"content-type": "text/html"}, text="consent/login body"),
    ])
    challenge_trace, _delays = _guard(challenge)
    with pytest.raises(yahoo._YahooRequestAbort) as blocked:
        challenge.get(_CHART_URL)
    assert blocked.value.failure.code == "FREE_DATA_UPSTREAM_ACCESS_CHALLENGE"
    assert challenge_trace.summary()["request_events"][0]["outcome"] == "access_challenge"

    chart_error = _Session([
        _Response(payload={"chart": {"result": None, "error": {"code": "ServiceUnavailable", "description": "secret"}}}),
    ])
    error_trace, _delays = _guard(chart_error)
    with pytest.raises(yahoo._YahooRequestAbort) as rejected:
        chart_error.get(_CHART_URL)
    assert rejected.value.failure.code == "FREE_DATA_UPSTREAM_ERROR"
    assert "secret" not in str(rejected.value)
    assert error_trace.summary()["failure"]["endpoint"] == "chart"


@pytest.mark.parametrize(
    ("error", "expected_code"),
    [
        ({"code": "Too Many Requests", "description": "secret"}, "FREE_DATA_UPSTREAM_RATE_LIMITED"),
        ({"code": "Unauthorized", "description": "secret"}, "FREE_DATA_UPSTREAM_ACCESS_DENIED"),
        ({"code": "Region restriction", "description": "secret"}, "FREE_DATA_UPSTREAM_REGION_DENIED"),
    ],
)
def test_http_200_chart_refusals_are_classified_and_stopped(error, expected_code):
    session = _Session([_Response(payload={"chart": {"result": None, "error": error}})])
    trace, _delays = _guard(session)

    with pytest.raises(yahoo._YahooRequestAbort) as failure:
        session.get(_CHART_URL)

    assert failure.value.failure.code == expected_code
    assert len(session.calls) == 1
    assert trace.summary()["transport_call_count"] == 1
    assert error["description"] not in str(failure.value)


def test_operation_deadline_is_checked_before_transport_and_timeout_is_clamped():
    expired = _Session()
    values = iter((0.0, 1.0))
    _expired_trace, _delays = _guard(
        expired,
        operation_timeout=0.5,
        monotonic=lambda: next(values),
    )
    with pytest.raises(yahoo._YahooRequestAbort) as timeout:
        expired.get(_CHART_URL)
    assert timeout.value.failure.code == "FREE_DATA_OPERATION_TIMEOUT"
    assert expired.calls == []

    bounded = _Session([_Response()])
    _bounded_trace, _delays = _guard(
        bounded,
        operation_timeout=20.0,
        monotonic=lambda: 10.0,
    )
    bounded.get(_CHART_URL, timeout=90.0)
    assert bounded.calls[0][2]["timeout"] == 10.0
    assert bounded.calls[0][2]["allow_redirects"] is False


def test_no_cumulative_request_cap_is_added():
    count = 40
    session = _Session([_Response(status_code=404) for _ in range(count)])
    trace, _delays = _guard(session)

    for _ in range(count):
        session.get("https://fc.yahoo.com/")

    assert trace.summary()["transport_call_count"] == count
    assert trace.failure is None


def test_default_provider_dispatches_one_raw_date_batch_to_spawn_without_parent_import(monkeypatch):
    calls = []

    def forbidden_import(*_args, **_kwargs):
        pytest.fail("default yfinance import must stay inside the spawned worker")

    monkeypatch.setattr(yahoo.metadata, "version", lambda name: "1.4.1")
    monkeypatch.setattr(yahoo.importlib, "import_module", forbidden_import)
    monkeypatch.setattr(
        yahoo,
        "_run_yahoo_worker",
        lambda request, timeout: calls.append((request, timeout)) or {
            "protocol": 1,
            "status": "error",
            "error": {"code": "FREE_DATA_UPSTREAM_RATE_LIMITED", "message": "Yahoo rate limited this request."},
            "trace": {"by_ticker": {}},
        },
    )
    provider = yahoo.YahooFinanceAshareProvider(operation_timeout_seconds=7.0)

    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(
            ("600000.SH", "000001.SZ"),
            begin="2026-09-18",
            end="2026-09-21",
            adjusted=False,
        )

    assert failure.value.code == "FREE_DATA_UPSTREAM_RATE_LIMITED"
    assert len(calls) == 1
    assert calls[0][0]["symbols"] == ["600000.SH", "000001.SZ"]
    assert calls[0][0]["begin"] == "2026-09-18"
    assert calls[0][0]["end"] == "2026-09-21"
    assert calls[0][0]["adjusted"] is False
    assert calls[0][1] == 7.0


def test_public_session_download_stops_after_yfinance_swallows_guard_error(monkeypatch):
    session = _Session([_Response(status_code=403)])
    received = []

    def download(**kwargs):
        received.append(kwargs)
        try:
            kwargs["session"].get(_CHART_URL)
        except yahoo._YahooRequestAbort:
            return pd.DataFrame()
        return pd.DataFrame()

    def import_only_requests(name):
        assert name == "requests"
        return SimpleNamespace(Session=lambda: session)

    monkeypatch.setattr(yahoo.importlib, "import_module", import_only_requests)
    provider = yahoo.YahooFinanceAshareProvider(
        SimpleNamespace(download=download),
        operation_timeout_seconds=5.0,
    )
    provider._last_request_trace = {"by_ticker": {}}

    with pytest.raises(FreeMarketDataError) as failure:
        provider._download(
            "600000.SS",
            "2026-09-18",
            "2026-09-19",
            False,
            operation_timeout_seconds=5.0,
            guarded_session=True,
        )

    assert failure.value.code == "FREE_DATA_UPSTREAM_ACCESS_DENIED"
    assert len(session.calls) == 1
    assert received[0]["auto_adjust"] is False
    assert received[0]["session"] is session
    assert session.auth is yahoo._anonymous_auth_passthrough
    assert session.closed is True
    assert provider.last_request_trace["transport_call_count"] == 1


@pytest.fixture
def fake_worker_context(tmp_path, monkeypatch):
    class Process:
        def __init__(self, *, target, args, name):
            self.target = target
            self.args = args
            self.name = name
            self.behavior = None
            self.alive = False
            self.exitcode = None
            self.terminated = False
            self.killed = False
            self.closed = False

        def start(self):
            self.alive = True
            if self.behavior == "ok" or self.behavior == "bad-ipc":
                if self.behavior == "bad-ipc":
                    with open(self.args[1], "wb") as result_file:
                        result_file.write(b"not-json")
                else:
                    payload = {
                        "protocol": 1,
                        "status": "error",
                        "error": {"code": "FREE_DATA_UPSTREAM_RATE_LIMITED", "message": "Yahoo rate limited this request."},
                        "trace": {"by_ticker": {}},
                    }
                    with open(self.args[1], "w", encoding="utf-8") as result_file:
                        json.dump(payload, result_file)

        def join(self, _timeout=None):
            if self.behavior in ("ok", "bad-ipc", "exit"):
                self.alive = False
                self.exitcode = 9 if self.behavior == "exit" else 0

        def is_alive(self):
            return self.alive

        def terminate(self):
            self.terminated = True
            if self.behavior not in ("kill", "unreapable"):
                self.alive = False
                self.exitcode = -15

        def kill(self):
            self.killed = True
            if self.behavior != "unreapable":
                self.alive = False
                self.exitcode = -9

        def close(self):
            self.closed = True

    process = Process(target=None, args=(), name="fake")
    worker_dir = tmp_path / "yahoo-worker-fixture"
    monkeypatch.setattr(yahoo.tempfile, "mkdtemp", lambda **_kwargs: str(worker_dir))
    context = SimpleNamespace(Process=lambda **kwargs: Process(**kwargs))
    processes = []

    def make_process(**kwargs):
        candidate = Process(**kwargs)
        candidate.behavior = process.behavior
        processes.append(candidate)
        return candidate

    context.Process = make_process
    monkeypatch.setattr(yahoo.multiprocessing, "get_context", lambda method: context)
    monkeypatch.setattr(yahoo, "_YAHOO_LAST_WORKER_FINISHED", None)
    return process, processes, worker_dir


def test_worker_timeout_terminates_reaps_and_cleans_only_its_temp(fake_worker_context):
    control, processes, worker_dir = fake_worker_context
    control.behavior = "timeout"

    with pytest.raises(FreeMarketDataError) as failure:
        yahoo._run_yahoo_worker({"protocol": 1}, operation_timeout_seconds=0.1)

    worker = processes[0]
    assert failure.value.code == "FREE_DATA_OPERATION_TIMEOUT"
    assert worker.terminated is True
    assert worker.closed is True
    assert worker_dir.exists() is False


def test_worker_timeout_escalates_to_kill_when_terminate_does_not_stop_it(fake_worker_context):
    control, processes, worker_dir = fake_worker_context
    control.behavior = "kill"

    with pytest.raises(FreeMarketDataError) as failure:
        yahoo._run_yahoo_worker({"protocol": 1}, operation_timeout_seconds=0.1)

    worker = processes[0]
    assert failure.value.code == "FREE_DATA_OPERATION_TIMEOUT"
    assert worker.terminated is True
    assert worker.killed is True
    assert worker.closed is True
    assert worker_dir.exists() is False


def test_unreaped_worker_keeps_its_temp_directory(fake_worker_context):
    control, processes, worker_dir = fake_worker_context
    control.behavior = "unreapable"

    with pytest.raises(FreeMarketDataError) as failure:
        yahoo._run_yahoo_worker({"protocol": 1}, operation_timeout_seconds=0.1)

    worker = processes[0]
    assert failure.value.code == "FREE_DATA_WORKER_REAP_FAILED"
    assert worker.terminated is True
    assert worker.killed is True
    assert worker.closed is False
    assert worker_dir.exists() is True


def test_worker_nonzero_exit_is_reported_and_reaped(fake_worker_context):
    control, processes, worker_dir = fake_worker_context
    control.behavior = "exit"

    with pytest.raises(FreeMarketDataError) as failure:
        yahoo._run_yahoo_worker({"protocol": 1}, operation_timeout_seconds=2.0)

    assert failure.value.code == "FREE_DATA_WORKER_EXIT"
    assert processes[0].closed is True
    assert worker_dir.exists() is False


def test_worker_malformed_ipc_is_rejected_after_child_exit(fake_worker_context):
    control, processes, worker_dir = fake_worker_context
    control.behavior = "bad-ipc"

    with pytest.raises(FreeMarketDataError) as failure:
        yahoo._run_yahoo_worker({"protocol": 1}, operation_timeout_seconds=2.0)

    assert failure.value.code == "FREE_DATA_WORKER_IPC_INVALID"
    assert processes[0].closed is True
    assert worker_dir.exists() is False


def test_worker_converts_sdk_failure_to_sanitized_json_after_public_cache_setup(monkeypatch, tmp_path):
    events = []
    saved = []
    fake_client = SimpleNamespace(set_tz_cache_location=lambda path: events.append(("cache", path)))

    def fake_import(name):
        assert name == "yfinance"
        return fake_client

    def fail_fetch(self, *args, **kwargs):
        events.append(("data", kwargs["guarded_session"]))
        raise FreeMarketDataError("FREE_DATA_UPSTREAM_RATE_LIMITED", "Yahoo rate limited this request; stopped.")

    monkeypatch.setattr(yahoo.metadata, "version", lambda name: "1.4.1")
    monkeypatch.setattr(yahoo.importlib, "import_module", fake_import)
    monkeypatch.setattr(yahoo.YahooFinanceAshareProvider, "_fetch_daily_in_process", fail_fetch)
    monkeypatch.setattr(yahoo, "_write_yahoo_worker_payload", lambda path, payload: saved.append(payload))
    request = {
        "protocol": 1,
        "symbols": ["600000.SH"],
        "begin": "2026-09-18",
        "end": "2026-09-18",
        "adjusted": False,
        "timeout_seconds": 10.0,
        "operation_timeout_seconds": 60.0,
    }

    yahoo._yahoo_worker_entry(json.dumps(request), str(tmp_path / "result.json"), str(tmp_path / "cache"))

    assert events[0][0] == "cache"
    assert events[1] == ("data", True)
    assert saved[0]["status"] == "error"
    assert saved[0]["error"]["code"] == "FREE_DATA_UPSTREAM_RATE_LIMITED"
    assert "crumb" not in json.dumps(saved[0]).casefold()

