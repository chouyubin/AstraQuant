"""B7a: shared e2e fixtures for backtest integration tests.

The helper group is carried over from tests/test_backtest_isolation.py
(patterns already proven by four passing tests), renamed with an "e2e_"
prefix so importing this module never collides with the original file's
pytest collection.  Two knobs are exposed on top:

- patched_e2e_replay_transport(monkeypatch, transport_mode=...) wraps the
  same fake efinance-shaped transport with an 'online'/'offline' mode
  switch, shaped after tests/test_backtest_history_providers.py's failure
  switch (fail: Exception | None on the fake transport): "offline"
  raises fmd.FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", ...) --
  the exact failure class the provider's offline cache-fallback path
  classifies -- so the runner's replenish phase exercises cache-only reads.
- e2e_run_payload_overrides(**kw) returns the default 5-trading-day
  payload with keyword overrides (start/end/symbols/...).

Synthetic calendar: every weekday of the 60 calendar days before
2026-10-01; RANGE 2026-09-21..2026-09-25 is the 5 consecutive weekdays
ending there (no gaps).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import threading

from aq_next.backtest_runner import generate_backtest_id
from aq_next.data import free_market_data as fmd
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    build_calendar,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench

import _lease_support

TODAY = date(2026, 10, 1)
# Synthetic calendar: every weekday of the 60 calendar days before today.
CAL_DAYS: list[str] = []
_cursor = TODAY - timedelta(days=60)
while _cursor <= TODAY:
    if _cursor.weekday() < 5:
        CAL_DAYS.append(_cursor.isoformat())
    _cursor += timedelta(days=1)
RANGE_START = "2026-09-21"
RANGE_END = "2026-09-25"  # Friday: 5 consecutive trading days end there.
SYMBOL = "600519.SH"


def e2e_synthetic_calendar():
    return build_calendar(
        days=tuple(CAL_DAYS),
        market="CN-SH-SZ",
        calendar_id="backtest-e2e-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def e2e_fake_transport(dates=None, *, mode: str = "online"):
    """Deterministic efinance-shaped transport (no network).

    mode='online' serves fixed rows for every requested window;
    mode='offline' raises FreeMarketDataError(
    "FREE_DATA_UPSTREAM_UNAVAILABLE") on every call -- the failure shape
    the providers tests use to drive the offline cache-fallback path.
    """

    class _Stock:
        def get_quote_history(self, quote_id, *, beg, end, klt, fqt,
                              suppress_error, use_id_cache, quote_id_mode):
            if mode == "offline":
                raise fmd.FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE", "simulated outage"
                )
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


def patched_e2e_replay_transport(monkeypatch, dates=None, *, mode: str = "online"):
    """Patch the provider seam to the fake transport in the given mode."""
    transport = e2e_fake_transport(dates, mode=mode)
    import aq_next.data.backtest_history_providers as providers_mod

    # Synthetic local-acquisition time before this fixture's fixed replay
    # range. The rows remain controlled fixtures, not evidence about when a
    # real supplier exposed or revised historical values.
    real_now_value = providers_mod._now_value

    def fixture_receipt_time(clock):
        if clock is None:
            return datetime(2026, 9, 20, 16, 0, tzinfo=SHANGHAI)
        return real_now_value(clock)

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    monkeypatch.setattr(providers_mod, "_now_value", fixture_receipt_time)
    return transport


# ---------------------------------------------------------------------------
# budget stub: the deterministic zero-cost decision stub (B5/B6 pattern)
# ---------------------------------------------------------------------------


def make_e2e_stub_budget_client_factory(*, profile_lease: ProfileLease | None = None):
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
    url = "http://127.0.0.1:%d/v1" % server.server_port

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

    def factory(profile: Path, spec: dict, *, profile_lease: ProfileLease | None = None):
        # The budget store of a backtest run lives in that run's CHILD profile
        # (<data_root>/backtest/<backtest_id>).  While the runner drives the run
        # it already holds that child's lease -- issued to it by the data-root
        # lease through `child_profile_operation` -- so acquiring the child root
        # again here would raise PROFILE_IN_USE.  The data-root lease owns every
        # store under the run's child profile, so that is the lease a caller must
        # thread in; `profile.parent.parent` recovers it for callers that pass
        # nothing (profile == <data_root>/backtest/<backtest_id>).
        lease = profile_lease
        if lease is None:
            lease = _lease_support.at(Path(profile).parent.parent)
        store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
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

    def close_server():
        server.server_close()
        thread.join(timeout=5)
        if thread.is_alive():
            raise RuntimeError("E2E_BUDGET_SERVER_THREAD_DID_NOT_EXIT")

    factory.server_close = close_server  # type: ignore[attr-defined]
    factory.server_shutdown = server.shutdown  # type: ignore[attr-defined]
    factory.server_thread = thread  # type: ignore[attr-defined]
    factory._e2e_lifecycle_managed = True  # type: ignore[attr-defined]
    return factory


# ---------------------------------------------------------------------------
# workbench / payload / polling helpers (renamed, same proven shapes)
# ---------------------------------------------------------------------------


def close_e2e_stub_budget_client_factory(factory) -> None:
    """Stop the fixture HTTP server and wait for its serving thread to exit."""
    if factory is None or getattr(factory, "_e2e_closed", False):
        return
    shutdown = getattr(factory, "server_shutdown", None)
    close = getattr(factory, "server_close", None)
    if callable(shutdown):
        shutdown()
    if callable(close):
        close()
    thread = getattr(factory, "server_thread", None)
    if isinstance(thread, threading.Thread) and thread is not threading.current_thread():
        thread.join(timeout=5)
        if thread.is_alive():
            raise RuntimeError("E2E_BUDGET_SERVER_THREAD_DID_NOT_EXIT")
    try:
        factory._e2e_closed = True
    except (AttributeError, TypeError):
        pass


def close_e2e_workbench(bench: Workbench) -> None:
    """Join its replay worker, then close its parent-issued profile scope."""
    cleanup = getattr(bench, "_e2e_fixture_cleanup", None)
    if callable(cleanup):
        cleanup()


def make_e2e_workbench(tmp_path: Path, monkeypatch, *, request,
                       stub_budget=None,
                       transport_mode: str = "online",
                       profile_lease: ProfileLease | None = None,
                       runner_lease: ProfileLease | None = None) -> Workbench:
    """A Workbench whose backtest runner is fully synthetic and offline.

    The workbench root is <tmp>/data/profile -- the production layout.  The
    history transport is patched per "transport_mode":
    - 'online': the fake transport serves rows; the B1 cache inside the run
      profile is replenished over the (simulated) wire.
    - 'offline': the fake transport raises on every call; the run can only
      complete if the B1 cache already holds the requested range (an online
      round ran first -- see test_backtest_integration T-dual-source).

    The Workbench and BacktestRunner share the production profile lease for
    <tmp>/data/profile.  BacktestRunner creates each run profile under that
    root through its parent-issued child_profile_operation.  The request
    finalizer waits for every replay worker, closes the Workbench, then closes
    a lease created by this helper.
    """
    patched_e2e_replay_transport(monkeypatch, mode=transport_mode)
    workbench_root = tmp_path / "data" / "profile"
    if runner_lease is not None and profile_lease is not None and runner_lease is not profile_lease:
        raise ValueError("E2E_PROFILE_LEASE_OWNER_MISMATCH")
    selected_lease = profile_lease or runner_lease
    owns_profile_lease = selected_lease is None
    if selected_lease is None:
        selected_lease = _lease_support.at(workbench_root)

    try:
        bench = Workbench(workbench_root, profile_lease=selected_lease)
    except BaseException:
        if owns_profile_lease:
            selected_lease.close()
        raise

    def runner_factory():
        from aq_next.backtest_runner import BacktestRunner

        runner = BacktestRunner(
            data_root=workbench_root,
            profile_lease=selected_lease,
            today_provider=lambda: TODAY,
            calendar_factory=e2e_synthetic_calendar,
            backtest_id_factory=lambda: generate_backtest_id(
                datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI)
            ),
        )
        if stub_budget is not None:
            runner.budget_client_factory = stub_budget
        return runner

    monkeypatch.setattr(bench, "_backtest_runner", runner_factory)

    closed = False
    bench_closed = False
    profile_lease_closed = not owns_profile_lease
    original_close = bench.close

    def cleanup():
        nonlocal closed, bench_closed, profile_lease_closed
        if closed:
            return
        records = tuple(getattr(bench, "_close_workers", {}).values())
        threads = []
        for record in records:
            thread = record.get("thread")
            if isinstance(thread, threading.Thread) and thread not in threads:
                threads.append(thread)
        for thread in threads:
            if thread is not threading.current_thread() and thread.ident is not None:
                thread.join(timeout=30)
        live_threads = [thread for thread in threads if thread.is_alive()]
        if live_threads:
            for record in records:
                stop_event = record.get("stop_event")
                if isinstance(stop_event, threading.Event):
                    stop_event.set()
            for thread in live_threads:
                thread.join(timeout=15)
        if any(thread.is_alive() for thread in threads):
            raise RuntimeError("E2E_BACKTEST_WORKER_DID_NOT_EXIT")
        if not bench_closed:
            original_close()
            bench_closed = True
        if not profile_lease_closed:
            selected_lease.close()
            profile_lease_closed = True
        closed = True
        bench._e2e_fixture_cleanup = None

    bench._e2e_fixture_cleanup = cleanup
    if stub_budget is not None and not getattr(stub_budget, "_e2e_lifecycle_managed", False):
        request.addfinalizer(
            lambda factory=stub_budget: close_e2e_stub_budget_client_factory(factory)
        )
    request.addfinalizer(lambda workbench=bench: close_e2e_workbench(workbench))
    return bench


def e2e_run_payload_overrides(**overrides):
    payload = {
        "symbols": [SYMBOL],
        "start_date": RANGE_START,
        "end_date": RANGE_END,
        "initial_cash": "10000.00",
    }
    payload.update(overrides)
    return payload


def e2e_wait_for_terminal(bench: Workbench, backtest_id: str, timeout: float = 60.0):
    """Poll backtest_status until a terminal state (B6 test pattern).

    A poll can transiently raise BACKTEST_RUN_NOT_FOUND: the drive thread
    rewrites the run registry (backtest-runs.json) on every note() and the
    write is a plain non-atomic write_text, while backtest_status reads
    through an independent RunRegistry instance (no shared lock), so a
    truncated mid-write file parses as "no entry".  Within the polling
    window only that exact transient is retried; anything else, or the
    deadline, surfaces honestly below (no error is swallowed).
    """
    import time

    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            state = bench.execute("backtest_status", {"backtest_id": backtest_id})
        except ValueError as exc:
            text = str(exc)
            transient = (
                "BACKTEST_RUN_NOT_FOUND" in text
                or "BACKTEST_RUN_INTERNAL" in text
            )
            if not transient:
                raise
            last = exc
            time.sleep(0.05)
            continue
        except PermissionError as exc:
            # Windows: transient sharing violation on lease/lock files
            # while the drive thread rewrites them (B8a/REP-1 races).
            last = exc
            time.sleep(0.05)
            continue
        if state["status"] in {"STOPPED", "COMPLETED", "FAILED"}:
            # The registry's terminal state is persisted before runner.run()
            # unwinds its child_profile_operation.  Drain the owning worker
            # before a caller asks for the report, which also needs to admit
            # that same child profile.
            record = getattr(bench, "_close_workers", {}).get(backtest_id)
            thread = record.get("thread") if isinstance(record, dict) else None
            if isinstance(thread, threading.Thread) and thread is not threading.current_thread():
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
                if thread.is_alive():
                    raise AssertionError(
                        f"backtest {backtest_id} reached terminal state but its worker did not exit"
                    )
            return state
        last = state
        time.sleep(0.05)
    raise AssertionError(
        f"backtest {backtest_id} did not reach a terminal state; last={last!r}"
    )
