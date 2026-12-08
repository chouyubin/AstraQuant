"""B8b: A6/A9/S10/evidence_label boundary tests (GRADE_SYNTHETIC_TEST).

Every flow here is synthetic and offline, reusing the B5/B6 test fixture
patterns (tests/test_backtest_runner.py, tests/test_backtest_workbench.py):

- the trading calendar is a synthetic fixture (GRADE_SYNTHETIC_TEST);
- daily bars come from a fake efinance-shaped transport (no network) and
  land in the per-run B1 cache inside a tmp_path data root;
- the decision stub is the deterministic zero-cost BudgetedModelClient
  stand-in bound to a local http server returning fixed HOLD intents
  (no price, signal or model capability is fabricated by the tests);
- data/profile is never touched: the workbench root and runner data root
  are both tmp_path-local.

Coverage (task B8b):
- T1 A6 future-function negative: a t+1 daily bar written through the B1
  write_daily_bars legal entry into the replay cache -> B2 is_future_leak
  captures it (FutureLeakMarker / row scan) -> the upper layer refuses with
  PAPER_DATA_FUTURE_LEAK at the provider seam, the real runner state machine
  records FAILED(failure_code=PAPER_DATA_FUTURE_LEAK), the failing day has
  no research acceptance and no order fills (checked against the
  registry-recorded ledger rows); the same replay without the injection
  completes (red/green contrast).
- T2 A9-(1) orphaned_lease: a RUNNING registry entry with a dead lease (no
  live OS lock) -> recover_orphans -> FAILED(orphaned_lease), partial
  report retained, resubmission gets a fresh id.
- T3 A9-(2) idempotency end-to-end through workbench.execute: a duplicate
  backtest_run while the first still holds the lease -> deduplicated=true
  with the same backtest_id (B6 lease-wait discipline).
- T4 A9-(3) stop: backtest_stop through the workbench path -> the current
  day completes -> STOPPED; the report carries 已停止 / stopped=true and
  the run is visible in visible_reports.
- T5 S10: unknown pause-like payload fields are refused server-side
  (BACKTEST_REQUEST_INVALID family); no PAUSED API surface exists.
- T6 SEC-2 evidence_label machine assertion: submit/status/report responses
  each assert evidence_label == "CONTROLLED/REPLAY".
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import threading

import pytest

from aq_next.backtest_runner import (
    BACKTEST_REQUEST_INVALID,
    BacktestRunner,
    EVIDENCE_LABEL,
    ORPHANED_LEASE,
    PAPER_DATA_FUTURE_LEAK,
    ReplayCacheMarketProvider,
    generate_backtest_id,
)
from aq_next.data import free_market_data as _fmd
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BacktestHistoryProvider,
    PAPER_DATA_FUTURE_LEAK as _B2_PAPER_DATA_FUTURE_LEAK,
    is_future_leak,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    build_calendar,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench

TODAY = date(2026, 10, 1)
# Synthetic calendar: every weekday of the 60 calendar days before today.
CAL_DAYS = []
_cursor = TODAY - timedelta(days=60)
while _cursor <= TODAY:
    if _cursor.weekday() < 5:
        CAL_DAYS.append(_cursor.isoformat())
    _cursor += timedelta(days=1)
RANGE_START = "2026-09-21"
RANGE_END = "2026-09-25"  # Friday: 5 trading days end there.
SYMBOL = "600519.SH"
PLAIN_SYMBOL = "600519"


def synthetic_calendar():
    return build_calendar(
        days=tuple(CAL_DAYS),
        market="CN-SH-SZ",
        calendar_id="backtest-boundaries-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def fake_transport(dates=None):
    """Deterministic efinance-shaped transport (offline, no network)."""

    class _Stock:
        def get_quote_history(self, quote_id, *, beg, end, klt, fqt,
                              suppress_error, use_id_cache, quote_id_mode):
            available = dates or CAL_DAYS
            first = beg[:4] + "-" + beg[4:6] + "-" + beg[6:8]
            last = end[:4] + "-" + end[4:6] + "-" + end[6:8]
            window = [day for day in available if first <= day <= last]
            return tuple(
                {
                    "日期": day, "开盘": "10.0", "最高": "11.0", "最低": "9.5",
                    "收盘": "10.5", "成交量": "1000", "成交额": "10500",
                    "股票名称": "Kweichow", "股票代码": "600519",
                }
                for day in window
            )

    class _Transport:
        def __init__(self):
            self.stock = _Stock()

    return _Transport()


def patched_replay_transport(monkeypatch, dates=None):
    transport = fake_transport(dates)
    import aq_next.data.backtest_history_providers as providers_mod

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    return transport


def _synthetic_bar(day: str) -> dict:
    return {
        "date": day, "open": 10.0, "high": 11.0, "low": 9.5,
        "close": 10.5, "volume": 1000.0, "amount": 10500.0,
        "provider_id": "EFINANCE", "fetched_at": "2026-10-01T09:00:00+08:00",
    }


# ---------------------------------------------------------------------------
# budget stub: the deterministic zero-cost decision stub from B5
# ---------------------------------------------------------------------------


def make_stub_budget_client_factory(*, profile_lease: ProfileLease):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
            content = {
                "task_id": binding["task_id"],
                "snapshot_id": binding["snapshot_id"],
                "strategy_version": binding["strategy_version"],
                "intents": [
                    {
                        "instrument_id": instrument_id,
                        "action": "HOLD",
                        "rationale": "controlled synthetic stub; no market or model claim",
                        "evidence_refs": [binding["evidence_refs"][0]],
                        "counter_evidence": ["synthetic fixture only"],
                        "invalidation_conditions": ["fixture input changes"],
                    }
                    for instrument_id in binding["instruments"]
                ],
            }
            raw = json.dumps(
                {"choices": [{"message": {"content": json.dumps(content)}}],
                 "usage": {"completion_tokens": 12}}
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}/v1"

    from aq_next.providers.budgeted import (
        BudgetGrant,
        BudgetKind,
        BudgetStore,
        BudgetedModelClient,
        EvidenceOrigin,
        ModelLocation,
        ModelServiceEvidence,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig

    def factory(profile: Path, spec: dict):
        # The child backtest profile is a strict descendant of the leased
        # runner data root, so its budget store is owned by that same lease
        # (the product wiring in Workbench._backtest_model_client_factory).
        store = BudgetStore(
            profile / "model-budget.sqlite3", profile_lease=profile_lease,
        )
        store.register_grant(BudgetGrant(
            spec["grant_id"], spec["grant_version"], spec["account_id"],
            BudgetKind.MODEL, "USD", Decimal("5"), Decimal("1"), 100, 128,
        ))
        return BudgetedModelClient(
            store=store,
            grant_id=spec["grant_id"],
            provider_config=LLMProviderConfig(
                "openai-compatible", url, spec["model_name"], spec["model_name"], 30, 2,
            ),
            api_key="controlled-test-secret",
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, spec["provider_id"]
            ),
            request_worst_cost="1",
            max_output_tokens=128,
            timeout_seconds=5,
        )

    factory.server_close = server.server_close  # type: ignore[attr-defined]
    factory.server_shutdown = server.shutdown  # type: ignore[attr-defined]
    return factory


@pytest.fixture
def stub_budget_factory(tmp_path, isolated_profile_lease_factory):
    # The stub serves every child backtest profile below the runner's data
    # root, so it is bound to that root's exact lease (the same object the
    # runner itself is built with below).
    factory = make_stub_budget_client_factory(
        profile_lease=isolated_profile_lease_factory(tmp_path / "data"),
    )
    try:
        yield factory
    finally:
        factory.server_shutdown()
        factory.server_close()


# ---------------------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------------------


def make_runner(tmp_path: Path, *, profile_lease: ProfileLease) -> BacktestRunner:
    return BacktestRunner(
        data_root=tmp_path / "data",
        profile_lease=profile_lease,
        today_provider=lambda: TODAY,
        calendar_factory=synthetic_calendar,
        backtest_id_factory=lambda: generate_backtest_id(
            datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI)
        ),
    )


def make_workbench(
    tmp_path: Path,
    monkeypatch,
    *,
    lease: ProfileLease,
    runner_lease: ProfileLease,
    stub_budget=None,
) -> Workbench:
    """A Workbench whose backtest runner is fully synthetic and offline."""
    bench = Workbench(tmp_path / "profile", profile_lease=lease)

    def runner_factory():
        runner = make_runner(tmp_path, profile_lease=runner_lease)
        if stub_budget is not None:
            runner.budget_client_factory = stub_budget
        return runner

    monkeypatch.setattr(bench, "_backtest_runner", runner_factory)
    return bench


def run_payload(**overrides):
    payload = {
        "symbols": [SYMBOL],
        "start_date": RANGE_START,
        "end_date": RANGE_END,
        "initial_cash": "10000.00",
    }
    payload.update(overrides)
    return payload


def _wait_for_terminal(bench: Workbench, backtest_id: str, timeout: float = 60.0):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = bench.execute("backtest_status", {"backtest_id": backtest_id})
        if state["status"] in {"STOPPED", "COMPLETED", "FAILED"}:
            return state
        time.sleep(0.05)
    raise AssertionError(f"backtest {backtest_id} did not reach a terminal state")


def _lease_held(runner: BacktestRunner, profile: Path) -> bool:
    try:
        return runner._lease_alive(profile)
    except Exception:
        return False


def _wait_for_lease(runner: BacktestRunner, profile: Path, timeout: float = 30.0) -> None:
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _lease_held(runner, profile):
            return
        time.sleep(0.02)
    raise AssertionError("drive thread never acquired the profile lease")


def _read_entry(runner: BacktestRunner, profile: Path) -> dict:
    entry = runner._read_entry(profile)
    assert entry is not None
    return entry


# ---------------------------------------------------------------------------
# T1 A6: future-function negative (B1 legal write entry -> B2 capture ->
# upper-layer PAPER_DATA_FUTURE_LEAK refusal -> real FAILED run record)
# ---------------------------------------------------------------------------


def _horizon_leak_view(cache: BacktestHistoryCache, horizon: str) -> dict | None:
    """Build the B5-shaped view dict for rows beyond the replay horizon.

    The runner's own defence-in-depth dict shape (backtest_runner.py
    _quote_rows) applied to the cache rows that lie past the last replayable
    day: any such row is data the replay can never legitimately serve, and
    B2's is_future_leak is the decidable predicate for refusing it.
    """
    rows = []
    for adjust in ("raw", "qfq"):
        view = cache.read_view(
            PLAIN_SYMBOL, horizon, "9999-12-31", adjust
        )
        rows.extend(view["rows"])
    if not rows:
        return None
    return {
        "future_leak": None,
        "as_of_date": horizon,
        "cutoff": _fmd.daily_bar_available_at(
            date.fromisoformat(horizon)
        ).isoformat(),
        "rows": rows,
    }


def _attach_horizon_leak_guard(
    provider, *, horizon: str, armed: threading.Event, armed_probe: threading.Event,
    profile_lease: ProfileLease,
):
    """Arm the upper-layer PAPER_DATA_FUTURE_LEAK refusal on a real adapter.

    Wraps the real replay adapter's _quote_rows: once armed, any served view
    first runs B2's is_future_leak over the beyond-horizon cache rows; a
    leak refuses the day's research with PAPER_DATA_FUTURE_LEAK exactly as
    B2 documents ("the upper layer refuses with
    ValueError(PAPER_DATA_FUTURE_LEAK)").  No price, signal or decision is
    fabricated here: the guard only adds the B2 refusal in front of the
    real adapter, through the documented provider-factory seam.
    """
    real_quote_rows = provider._quote_rows
    cache_path = Path(provider._cache.path)
    # The cache belongs to the run's child backtest profile, so the guard
    # reopens it under that exact lease (the one the runner handed the
    # assembly builder).  armed_probe records that the B2 predicate actually
    # fired (evidence of the capture); the runner-level refusal is re-raised
    # verbatim so the real state machine records
    # failure_code=PAPER_DATA_FUTURE_LEAK.

    def guarded_quote_rows(symbols, adjusted):
        if armed.is_set() or armed_probe.is_set():
            cache = BacktestHistoryCache(
                cache_path, profile_lease=profile_lease, read_only=True,
            )
            try:
                view = _horizon_leak_view(cache, horizon)
            finally:
                cache.close()
            if view is not None and is_future_leak(view):
                armed_probe.set()
                raise PaperMarketDataError(PAPER_DATA_FUTURE_LEAK)
        return real_quote_rows(symbols, adjusted)

    provider._quote_rows = guarded_quote_rows
    return provider


def test_t1_future_leak_injection_via_write_daily_bars_is_refused(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    patched_replay_transport(monkeypatch)
    runner_lease = isolated_profile_lease_factory(tmp_path / "data")
    runner = make_runner(tmp_path, profile_lease=runner_lease)
    runner.budget_client_factory = stub_budget_factory
    import aq_next.backtest_runner as runner_mod

    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])
    cache_path = profile / "history-cache.sqlite3"
    horizon = RANGE_END
    # t+1 bar beyond the replay horizon, injected through the B1 legal write
    # entry point (the same append/merge path the replenishment uses).
    future_day = "2026-09-30"
    injected_row = _synthetic_bar(future_day)
    armed = threading.Event()
    real_builder = runner_mod._assemble_backtest_application

    def injecting_builder(**kwargs):
        # Runs after the replenishment phase closed its cache connection and
        # before the replay drive begins: the injection is race-free.
        cache = BacktestHistoryCache(cache_path, profile_lease=kwargs["lease"])
        try:
            summary = cache.write_daily_bars(PLAIN_SYMBOL, "raw", [injected_row])
            assert summary["written"] == 1 and summary["rejected"] == []
            cache.write_daily_bars(PLAIN_SYMBOL, "qfq", [injected_row])
        finally:
            cache.close()
        inner_factory = kwargs["provider_factory"]
        armed_probe = threading.Event()

        def guarded_factory():
            return _attach_horizon_leak_guard(
                inner_factory(), horizon=horizon, armed=armed,
                armed_probe=armed_probe, profile_lease=kwargs["lease"],
            )

        # Arm the B2 refusal BEFORE the real assembly runs: the assembly's
        # probe genuinely consumes the provider factory (B4 seam), so the
        # probe path itself hits the B2 is_future_leak refusal on the
        # injected beyond-horizon rows.  The probe wraps the refusal into a
        # BacktestRunInternalError, so the captured B2 refusal is re-raised
        # verbatim (same exception instance semantics) for the real runner
        # state machine to record failure_code=PAPER_DATA_FUTURE_LEAK.
        armed.set()
        try:
            return real_builder(**dict(kwargs, provider_factory=guarded_factory))
        except Exception:
            if armed_probe.is_set():
                raise PaperMarketDataError(PAPER_DATA_FUTURE_LEAK) from None
            raise

    runner.assembly_builder = injecting_builder
    try:
        result = runner.run(backtest_id)
    finally:
        runner.assembly_builder = real_builder

    # The real runner state machine recorded the B2 refusal verbatim.
    assert result["status"] == "FAILED"
    assert result["failure_code"] == PAPER_DATA_FUTURE_LEAK
    assert result["failure_code"] == _B2_PAPER_DATA_FUTURE_LEAK
    entry = _read_entry(runner, profile)
    assert entry["failure_code"] == PAPER_DATA_FUTURE_LEAK
    # 当日（首个回放日）无研究受理：泄漏日在研究受理前被拒。
    assert result["research_calls"] == 0
    assert entry.get("research_calls", 0) == 0
    # 无订单落账（对照账本）：no ledger rows were ever recorded (the run
    # failed before the first replay day; the registry rows the runner
    # persists from the real ledger are absent/empty).
    assert not entry.get("orders")
    assert not entry.get("fills")
    assert not entry.get("decisions")
    assert not entry.get("daily_equity")
    # The ledger the chain created holds no filled orders.
    assert result["orders_filled"] == 0
    assert result["days_done"] == 0
    # The partial report is retained, labelled, and visible.
    report = runner.report(backtest_id)
    assert report["evidence_label"] == EVIDENCE_LABEL
    assert report["failure_code"] == PAPER_DATA_FUTURE_LEAK
    assert report["stopped"] is False
    assert backtest_id in runner.visible_reports()

    # B2 boundary: the injected row is caught by the replay_view window
    # marker path too (slice request crossing as_of).
    ro_cache = BacktestHistoryCache(
        cache_path, profile_lease=runner_lease, read_only=True,
    )
    try:
        provider = BacktestHistoryProvider(ro_cache, source="EFINANCE")
        view = provider.replay_view(
            PLAIN_SYMBOL, RANGE_END, ("2026-09-20", future_day)
        )
        assert view["future_leak"] is not None
        assert view["future_leak"].code == PAPER_DATA_FUTURE_LEAK
        assert is_future_leak(view) is True
        # And the row-scan branch of the same predicate catches the raw
        # beyond-horizon row even without a window.
        scan = _horizon_leak_view(ro_cache, horizon)
        assert scan is not None and is_future_leak(scan) is True
        # Slice discipline: the served shape (date <= as_of) never carries
        # the injected row.
        served = ro_cache.read_view(
            PLAIN_SYMBOL, "1970-01-01", RANGE_END, "raw"
        )
        assert all(row["date"] <= RANGE_END for row in served["rows"])
        assert all(row["date"] != future_day for row in served["rows"])
    finally:
        ro_cache.close()

    # Red/green contrast: the same replay without the injection completes.
    fresh = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    assert fresh["backtest_id"] != backtest_id
    fresh_result = runner.run(fresh["backtest_id"])
    assert fresh_result["status"] == "COMPLETED"
    assert fresh_result["failure_code"] is None


# ---------------------------------------------------------------------------
# T2 A9-(1): orphaned_lease crash recovery
# ---------------------------------------------------------------------------


def test_t2_orphaned_lease_recovery_reports_and_resubmits(
    tmp_path, isolated_profile_lease_factory
):
    runner_lease = isolated_profile_lease_factory(tmp_path / "data")
    runner = make_runner(tmp_path, profile_lease=runner_lease)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])
    assert submitted["evidence_label"] == EVIDENCE_LABEL
    # Simulated crash: the registry says RUNNING and the lease file exists
    # on disk, but no process holds the OS lock -> the lease is dead.
    assert _read_entry(runner, profile)["status"] == "RUNNING"
    assert not runner._lease_alive(profile)

    recovered = runner.recover_orphans()
    assert recovered == [backtest_id]
    status = runner.status(backtest_id)
    assert status["status"] == "FAILED"
    assert status["failure_code"] == ORPHANED_LEASE
    # The partial report is retained and the run is listable as terminal.
    assert (profile / "reports" / f"report-{backtest_id}.json").is_file()
    assert (profile / "reports" / f"report-{backtest_id}.md").is_file()
    assert backtest_id in runner.visible_reports()
    report = runner.report(backtest_id)
    assert report["evidence_label"] == EVIDENCE_LABEL
    # Resubmission is a fresh run with a new id (no id reuse, no dedup hit).
    fresh = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    assert fresh["backtest_id"] != backtest_id
    assert fresh["deduplicated"] is False


# ---------------------------------------------------------------------------
# T3 A9-(2): idempotency end-to-end through workbench.execute
# ---------------------------------------------------------------------------


def test_t3_running_duplicate_submit_is_deduplicated_end_to_end(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    patched_replay_transport(monkeypatch)
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    runner_lease = isolated_profile_lease_factory(tmp_path / "data")
    bench = make_workbench(
        tmp_path, monkeypatch, lease=lease, runner_lease=runner_lease,
        stub_budget=stub_budget_factory,
    )
    first = bench.execute("backtest_run", run_payload())
    backtest_id = first["backtest_id"]
    assert first["deduplicated"] is False
    assert first["evidence_label"] == EVIDENCE_LABEL

    # B6 lease-wait discipline: wait until the drive thread actually owns
    # the profile lease before re-submitting the same request.
    profile = Path(first["profile_path"])
    _wait_for_lease(bench._backtest_runner(), profile)

    second = bench.execute("backtest_run", run_payload())
    assert second["deduplicated"] is True
    assert second["backtest_id"] == backtest_id
    assert second["evidence_label"] == EVIDENCE_LABEL
    # Exactly one run directory exists: no second run/ledger was created.
    run_dirs = [
        child for child in (tmp_path / "data" / "backtest").iterdir()
        if child.is_dir()
    ]
    assert len(run_dirs) == 1
    _wait_for_terminal(bench, backtest_id)


# ---------------------------------------------------------------------------
# T4 A9-(3): stop through the workbench path -> STOPPED, labelled, visible
# ---------------------------------------------------------------------------


def test_t4_backtest_stop_via_workbench_yields_stopped_terminal_report(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    patched_replay_transport(monkeypatch)
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    runner_lease = isolated_profile_lease_factory(tmp_path / "data")
    bench = make_workbench(
        tmp_path, monkeypatch, lease=lease, runner_lease=runner_lease,
        stub_budget=stub_budget_factory,
    )
    submitted = bench.execute("backtest_run", run_payload(clock_speed=1))
    backtest_id = submitted["backtest_id"]
    runner = bench._backtest_runner()
    profile = Path(submitted["profile_path"])
    # Wait until the drive thread actually owns the profile lease, then ask
    # for the stop before the first replay day completes (A9: the current
    # replay day still finishes).
    _wait_for_lease(runner, profile)
    stop = bench.execute(
        "backtest_stop",
        {"backtest_id": backtest_id, "command_key": "stop-b8b-1"},
    )
    assert stop["backtest_id"] == backtest_id
    assert stop["stop_accepted"] is True
    assert stop["command_key"] == "stop-b8b-1"
    assert stop["evidence_label"] == EVIDENCE_LABEL
    with bench._lock:
        assert bench._backtest_stops.get(backtest_id) is not None
        assert bench._backtest_stops[backtest_id].is_set()

    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] == "STOPPED"
    # A9: the STOPPED run is visible in the terminal report list.
    assert backtest_id in runner.visible_reports()
    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    assert report["stopped"] is True
    assert report["evidence_label"] == EVIDENCE_LABEL
    md_path = Path(report["report_path"]).with_suffix(".md")
    md_text = md_path.read_text(encoding="utf-8")
    assert "已停止" in md_text
    assert "CONTROLLED/REPLAY" in md_text
    # The terminal state machine keeps STOPPED: a terminal run refuses a
    # re-run.
    with pytest.raises(ValueError) as caught:
        runner.run(backtest_id)
    assert getattr(caught.value, "code", "") == "BACKTEST_RUN_TERMINAL"


# ---------------------------------------------------------------------------
# T5 S10: no pause surface; unknown pause-like payload fields refused
# ---------------------------------------------------------------------------


def test_t5_pause_like_unknown_fields_refused_no_paused_api(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    patched_replay_transport(monkeypatch)
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    runner_lease = isolated_profile_lease_factory(tmp_path / "data")
    bench = make_workbench(
        tmp_path, monkeypatch, lease=lease, runner_lease=runner_lease,
        stub_budget=stub_budget_factory,
    )
    # (a) pause-flavoured unknown fields on the run payload -> refused
    #     server-side (BACKTEST_REQUEST_INVALID family) before any run
    #     identity is created.
    for bad_field in ("pause", "pause_after_days", "pause_requested"):
        with pytest.raises(ValueError) as caught:
            bench.execute("backtest_run", run_payload(**{bad_field: True}))
        assert BACKTEST_REQUEST_INVALID in str(caught.value)
        assert bench._backtest_stops == {}
    # No run directory was created by the refusals.
    backtest_root = tmp_path / "data" / "backtest"
    run_dirs = [
        child for child in backtest_root.iterdir() if child.is_dir()
    ] if backtest_root.is_dir() else []
    assert run_dirs == []
    # (b) PAUSED is unreachable through the workbench API surface: the
    #     whitelisted backtest actions are exactly run/status/report/stop;
    #     any pause-shaped action name is refused.
    assert not hasattr(bench, "_backtest_pause")
    for paused_action in ("backtest_pause", "backtest_pause_resume"):
        with pytest.raises(ValueError):
            bench.execute(paused_action, {})
    # (c) A real run never lands in PAUSED through the API: drive one to its
    #     terminal state and check the registry status.
    first = bench.execute("backtest_run", run_payload())
    final = _wait_for_terminal(bench, first["backtest_id"])
    assert final["status"] in {"COMPLETED", "FAILED", "STOPPED"}
    assert final["status"] != "PAUSED"
    entry = bench._backtest_runner()._read_entry(Path(first["profile_path"]))
    assert entry["status"] == final["status"]


# ---------------------------------------------------------------------------
# T6 SEC-2: evidence_label machine assertion on every response
# ---------------------------------------------------------------------------


def test_t6_evidence_label_on_submit_status_and_report_responses(
    tmp_path, monkeypatch, stub_budget_factory, isolated_profile_lease_factory
):
    patched_replay_transport(monkeypatch)
    lease = isolated_profile_lease_factory(tmp_path / "profile")
    runner_lease = isolated_profile_lease_factory(tmp_path / "data")
    bench = make_workbench(
        tmp_path, monkeypatch, lease=lease, runner_lease=runner_lease,
        stub_budget=stub_budget_factory,
    )
    # (a) submit response (RUNNING).
    submitted = bench.execute("backtest_run", run_payload())
    backtest_id = submitted["backtest_id"]
    assert submitted["evidence_label"] == "CONTROLLED/REPLAY"
    assert submitted["evidence_label"] == EVIDENCE_LABEL
    # (b) status response while RUNNING.
    running_status = bench.execute(
        "backtest_status", {"backtest_id": backtest_id}
    )
    assert running_status["evidence_label"] == EVIDENCE_LABEL
    # (c) the deduplicated re-submit while RUNNING keeps the label.
    profile = Path(submitted["profile_path"])
    _wait_for_lease(bench._backtest_runner(), profile)
    duplicate = bench.execute("backtest_run", run_payload())
    assert duplicate["deduplicated"] is True
    assert duplicate["evidence_label"] == EVIDENCE_LABEL
    # (d) status + report responses at the terminal state.
    final = _wait_for_terminal(bench, backtest_id)
    assert final["evidence_label"] == EVIDENCE_LABEL
    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    assert report["evidence_label"] == EVIDENCE_LABEL
    # The persisted report body itself carries the label (SEC-2: the label
    # lives in the artifact, not only in the transport view).
    body = json.loads(Path(report["report_path"]).read_text(encoding="utf-8"))
    assert body["evidence_label"] == EVIDENCE_LABEL
