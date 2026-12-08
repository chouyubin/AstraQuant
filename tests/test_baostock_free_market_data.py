from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
import json
import multiprocessing
import threading
import time

import pytest

import aq_next.data.baostock_free_market_data as baostock_module
from aq_next.data.baostock_free_market_data import (
    BAOSTOCK_CONTRACT_ID,
    BAOSTOCK_DAILY_CALL_LIMIT,
    BAOSTOCK_PROVIDER_ID,
    BaoStockAshareProvider,
    _PersistentRequestBudget,
)
from aq_next.data.free_market_data import FreeMarketDataError, SHANGHAI


FIELDS = [
    "date", "code", "open", "high", "low", "close", "preclose", "volume",
    "amount", "adjustflag", "turn", "tradestatus", "pctChg", "isST",
]


def _row(*, day="2026-10-08", code="sh.600519", close="123.45", status="1", adjustflag="3"):
    return [
        day, code, "120.00", "124.00", "119.00", close, "118.00", "1000", "123450.00",
        adjustflag, "0.5", status, "1.2", "0",
    ]


class _Result:
    def __init__(self, rows=(), *, fields=None, error_code="0"):
        self.fields = list(FIELDS if fields is None else fields)
        self.error_code = error_code
        self.error_msg = "stub"
        self._rows = iter(rows)
        self._current = None

    def next(self):
        try:
            self._current = next(self._rows)
            return True
        except StopIteration:
            return False

    def get_row_data(self):
        return list(self._current)


class _Client:
    def __init__(self, result_factory=None):
        self.calls = []
        self.result_factory = result_factory or (lambda code, **kwargs: _Result([_row(code=code)]))
        self.login_count = 0
        self.logout_count = 0

    def login(self):
        self.login_count += 1
        return type("Login", (), {"error_code": "0"})()

    def logout(self):
        self.logout_count += 1
        return type("Logout", (), {"error_code": "0"})()

    def query_history_k_data_plus(self, code, fields, **kwargs):
        self.calls.append((code, fields, kwargs))
        return self.result_factory(code, **kwargs)


class _FakeClock:
    def __init__(self):
        self.now = datetime(2026, 10, 9, 9, 0, tzinfo=SHANGHAI)
        self.elapsed = 1.0

    def wall(self):
        return self.now

    def monotonic(self):
        return self.elapsed

    def sleep(self, seconds):
        self.now += timedelta(seconds=seconds)
        self.elapsed += seconds


class _SharedActiveClient(_Client):
    def __init__(self, active, peak, guard):
        super().__init__()
        self.active = active
        self.peak = peak
        self.guard = guard

    def query_history_k_data_plus(self, code, fields, **kwargs):
        with self.guard:
            self.active.value += 1
            self.peak.value = max(self.peak.value, self.active.value)
        try:
            time.sleep(0.2)
            return super().query_history_k_data_plus(code, fields, **kwargs)
        finally:
            with self.guard:
                self.active.value -= 1


def _budget_process_worker(budget_path, limit, output):
    # The worker constructs everything after spawn so no live session or
    # client object is inherited across process boundaries.
    baostock_module.BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS = 0.0
    client = _Client()
    provider = BaoStockAshareProvider(
        client=client,
        _request_budget=_PersistentRequestBudget(path=budget_path, limit=limit),
    )
    try:
        quotes = provider.fetch_daily(
            ["600519.SH"], begin="2026-10-08", end="2026-10-08"
        )
        output.put(("ok", len(quotes), client.login_count))
    except FreeMarketDataError as exc:
        output.put(("error", exc.code, client.login_count))


def _concurrent_budget_process_worker(budget_path, start, active, peak, guard, output):
    baostock_module.BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS = 0.0
    client = _SharedActiveClient(active, peak, guard)
    provider = BaoStockAshareProvider(
        client=client,
        _request_budget=_PersistentRequestBudget(
            path=budget_path, limit=6, lock_wait_seconds=10.0
        ),
    )
    if not start.wait(timeout=10):
        output.put(("error", "START_TIMEOUT"))
        return
    try:
        quotes = provider.fetch_daily(
            ["600519.SH"], begin="2026-10-08", end="2026-10-08"
        )
        output.put(("ok", len(quotes)))
    except FreeMarketDataError as exc:
        output.put(("error", exc.code))


def _provider(client, *, budget_path, budget=None, clock=None):
    fake_clock = clock or _FakeClock()
    return BaoStockAshareProvider(
        client=client,
        clock=fake_clock.wall,
        monotonic=fake_clock.monotonic,
        sleeper=fake_clock.sleep,
        _request_budget=budget or _PersistentRequestBudget(path=budget_path),
    )


def test_daily_raw_history_uses_official_sdk_shape_and_retains_unknowns(tmp_path):
    client = _Client()
    provider = _provider(client, budget_path=tmp_path / "budget")

    quotes = provider.fetch_daily(("600519.SH",), begin="2026-10-08", end="2026-10-08")

    assert len(quotes) == 1
    quote = quotes[0]
    assert quote.source == "BAOSTOCK"
    assert quote.provider_id == BAOSTOCK_PROVIDER_ID
    assert quote.provider_contract_id == BAOSTOCK_CONTRACT_ID
    assert quote.source_available_at is None
    assert len(quote.raw_row_sha256) == 64
    metadata = json.loads(quote.upstream)
    assert metadata["tradestatus"] == "1"
    assert metadata["preclose"] == "118.00"
    assert quote.adjustment == "RAW_BAOSTOCK_UNADJUSTED_3"
    assert quote.volume == 1000
    assert quote.amount_cny == Decimal("123450.00")
    assert client.calls[0][0] == "sh.600519"
    assert client.calls[0][2] == {
        "start_date": "2026-10-08",
        "end_date": "2026-10-08",
        "frequency": "d",
        "adjustflag": "3",
    }
    assert client.login_count == client.logout_count == 1


def test_forward_adjustment_is_explicitly_marked_for_research(tmp_path):
    client = _Client(result_factory=lambda code, **kwargs: _Result([_row(code=code, adjustflag="2")]))

    quote = _provider(client, budget_path=tmp_path / "budget").fetch_daily(
        ["600519"], begin="2026-10-08", end="2026-10-08", adjusted=True
    )[0]

    assert client.calls[0][2]["adjustflag"] == "2"
    assert quote.adjustment == "RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2"
    assert json.loads(quote.upstream)["adjustflag"] == "2"


def test_suspended_daily_close_is_kept_as_history_and_marked_non_authoritative(tmp_path):
    client = _Client(result_factory=lambda code, **kwargs: _Result([_row(code=code, status="0")]))

    provider = _provider(client, budget_path=tmp_path / "budget")
    quote = provider.fetch_daily(
        ["600519.SH"], begin="2026-10-08", end="2026-10-08"
    )[0]

    assert quote.close == Decimal("123.45")
    assert json.loads(quote.upstream)["tradestatus"] == "0"
    assert provider.capabilities.paper_confirmation is False


def test_capabilities_do_not_claim_minute_or_event_coverage(tmp_path):
    capabilities = _provider(_Client(), budget_path=tmp_path / "budget").capabilities

    assert capabilities.display is True
    assert capabilities.research is True
    assert capabilities.paper_confirmation is False
    assert capabilities.data_domains == ("historical_daily_bars",)
    assert "17:30" in capabilities.delay_label
    assert any("CORPORATE_ACTION" in reason for reason in capabilities.reasons)


def test_daily_request_budget_rejects_batch_before_login_or_query(tmp_path):
    client = _Client()
    provider = _provider(
        client,
        budget_path=tmp_path / "budget",
        budget=_PersistentRequestBudget(path=tmp_path / "budget", limit=1),
    )

    with pytest.raises(FreeMarketDataError) as raised:
        provider.fetch_daily(
            ["600519.SH", "000001.SZ"], begin="2026-10-08", end="2026-10-08"
        )

    assert raised.value.code == "BAOSTOCK_DAILY_REQUEST_LIMIT"
    assert client.login_count == 0
    assert client.calls == []
    assert BAOSTOCK_DAILY_CALL_LIMIT == 50_000


def test_persistent_request_budget_survives_process_restart(tmp_path):
    context = multiprocessing.get_context("spawn")
    budget_path = str(tmp_path / "shared-budget")
    output = context.Queue()

    first = context.Process(target=_budget_process_worker, args=(budget_path, 3, output))
    first.start()
    first.join(timeout=15)
    assert not first.is_alive()
    assert first.exitcode == 0
    assert output.get(timeout=3) == ("ok", 1, 1)

    # A new process with a fresh adapter still sees the previous process's
    # reservation and fails before login when the daily cap is exhausted.
    second = context.Process(target=_budget_process_worker, args=(budget_path, 3, output))
    second.start()
    second.join(timeout=15)
    assert not second.is_alive()
    assert second.exitcode == 0
    assert output.get(timeout=3) == ("error", "BAOSTOCK_DAILY_REQUEST_LIMIT", 0)
    output.close()
    output.join_thread()


def test_persistent_budget_lock_serializes_sessions_across_processes(tmp_path):
    context = multiprocessing.get_context("spawn")
    budget_path = str(tmp_path / "shared-budget")
    start = context.Event()
    active = context.Value("i", 0)
    peak = context.Value("i", 0)
    guard = context.Lock()
    output = context.Queue()
    workers = [
        context.Process(
            target=_concurrent_budget_process_worker,
            args=(budget_path, start, active, peak, guard, output),
        )
        for _ in range(2)
    ]
    for worker in workers:
        worker.start()
    start.set()
    for worker in workers:
        worker.join(timeout=20)

    assert all(not worker.is_alive() and worker.exitcode == 0 for worker in workers)
    assert sorted(output.get(timeout=3) for _ in workers) == [("ok", 1), ("ok", 1)]
    assert peak.value == 1
    assert active.value == 0
    output.close()
    output.join_thread()


def test_corrupt_budget_file_fails_closed_before_sdk_login(tmp_path):
    budget_path = tmp_path / "corrupt-budget"
    budget_path.write_bytes(b"not a valid budget")
    client = _Client()
    provider = _provider(client, budget_path=budget_path)

    with pytest.raises(FreeMarketDataError) as raised:
        provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

    assert raised.value.code == "BAOSTOCK_BUDGET_INVALID"
    assert client.login_count == 0
    assert client.calls == []


def test_unavailable_budget_directory_fails_closed_before_sdk_login(tmp_path):
    client = _Client()
    provider = _provider(client, budget_path=tmp_path / "missing" / "budget")

    with pytest.raises(FreeMarketDataError) as raised:
        provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

    assert raised.value.code == "BAOSTOCK_BUDGET_UNAVAILABLE"
    assert client.login_count == 0
    assert client.calls == []


def test_unavailable_cross_process_lock_fails_closed_before_sdk_login(tmp_path, monkeypatch):
    def fail_lock(_fd):
        from aq_next.persistence.profile_lease import ProfileLeaseError

        raise ProfileLeaseError("PROFILE_LEASE_FAILED", "simulated OS lock failure")

    monkeypatch.setattr(baostock_module, "_profile_lock", fail_lock)
    client = _Client()
    provider = _provider(client, budget_path=tmp_path / "lock-failure-budget")

    with pytest.raises(FreeMarketDataError) as raised:
        provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")

    assert raised.value.code == "BAOSTOCK_GLOBAL_LOCK_UNAVAILABLE"
    assert client.login_count == 0
    assert client.calls == []


def test_history_calls_are_rate_limited_inside_the_serial_session(tmp_path):
    client = _Client()
    budget = _PersistentRequestBudget(path=tmp_path / "budget")
    fake_clock = _FakeClock()
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        fake_clock.sleep(seconds)

    provider = BaoStockAshareProvider(
        client=client,
        clock=fake_clock.wall,
        monotonic=fake_clock.monotonic,
        sleeper=sleep,
        _request_budget=budget,
    )

    provider.fetch_daily(
        ["600519.SH", "000001.SZ"], begin="2026-10-08", end="2026-10-08"
    )

    assert sleeps == [1.0, 1.0, 1.0]
    assert client.login_count == client.logout_count == 1
    assert len(client.calls) == 2


def test_logout_runs_when_query_fails(tmp_path):
    client = _Client(result_factory=lambda _code, **_kwargs: _Result(error_code="1001"))

    with pytest.raises(FreeMarketDataError) as raised:
        _provider(client, budget_path=tmp_path / "budget").fetch_daily(
            ["600519.SH"], begin="2026-10-08", end="2026-10-08"
        )

    assert raised.value.code == "BAOSTOCK_QUERY_FAILED"
    assert client.login_count == client.logout_count == 1


def test_response_security_and_range_are_checked(tmp_path):
    mismatched = _Client(result_factory=lambda _code, **_kwargs: _Result([_row(code="sz.000001")]))
    with pytest.raises(FreeMarketDataError) as wrong_security:
        _provider(mismatched, budget_path=tmp_path / "mismatch-budget").fetch_daily(
            ["600519.SH"], begin="2026-10-08", end="2026-10-08"
        )
    assert wrong_security.value.code == "FREE_DATA_SECURITY_MISMATCH"

    out_of_range = _Client(
        result_factory=lambda code, **_kwargs: _Result([_row(code=code, day="2026-10-07")])
    )
    with pytest.raises(FreeMarketDataError) as wrong_date:
        _provider(out_of_range, budget_path=tmp_path / "range-budget").fetch_daily(
            ["600519.SH"], begin="2026-10-08", end="2026-10-08"
        )
    assert wrong_date.value.code == "FREE_DATA_DATE_OUT_OF_RANGE"


def test_invalid_scope_and_dates_fail_before_opening_session(tmp_path):
    for index, (symbols, begin, end) in enumerate((
        (["600519.SH", "600519"], "2026-10-08", "2026-10-08"),
        (["600519.SH"], "20261008", "2026-10-08"),
        (["600519.SH"], "2026-10-09", "2026-10-08"),
    )):
        client = _Client()
        with pytest.raises(FreeMarketDataError):
            _provider(client, budget_path=tmp_path / f"budget-{index}").fetch_daily(
                symbols, begin=begin, end=end
            )
        assert client.login_count == 0


def test_sdk_sessions_are_serialized_across_provider_instances(tmp_path):
    active = 0
    max_active = 0
    state_lock = threading.Lock()
    first_query_entered = threading.Event()
    release_first_query = threading.Event()
    second_login_entered = threading.Event()

    class ConcurrentClient(_Client):
        def __init__(self, *, block_query=False, observe_login=False):
            super().__init__()
            self.block_query = block_query
            self.observe_login = observe_login

        def login(self):
            nonlocal active, max_active
            if self.observe_login:
                second_login_entered.set()
            with state_lock:
                active += 1
                max_active = max(max_active, active)
            return super().login()

        def query_history_k_data_plus(self, code, fields, **kwargs):
            if self.block_query:
                first_query_entered.set()
                release_first_query.wait(timeout=3)
            return super().query_history_k_data_plus(code, fields, **kwargs)

        def logout(self):
            nonlocal active
            with state_lock:
                active -= 1
            return super().logout()

    clients = [ConcurrentClient(block_query=True), ConcurrentClient(observe_login=True)]
    providers = [
        _provider(client, budget_path=tmp_path / f"thread-budget-{index}")
        for index, client in enumerate(clients)
    ]
    errors = []

    def run(provider, ready=None):
        try:
            if ready is not None:
                ready.set()
            provider.fetch_daily(["600519.SH"], begin="2026-10-08", end="2026-10-08")
        except Exception as exc:  # surfaced in the assertion below
            errors.append(exc)

    first = threading.Thread(target=run, args=(providers[0],))
    first.start()
    assert first_query_entered.wait(timeout=3)
    second_ready = threading.Event()
    second = threading.Thread(target=run, args=(providers[1], second_ready))
    second.start()
    assert second_ready.wait(timeout=3)
    # Give the second caller a chance to enter login; the session lock must keep
    # it out while the first caller still owns the SDK session.
    assert not second_login_entered.wait(timeout=0.1)
    release_first_query.set()
    threads = (first, second)
    for thread in threads:
        thread.join(timeout=5)

    assert not errors
    assert max_active == 1
    assert active == 0
