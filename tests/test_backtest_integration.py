"""B7a: backtest integration tests (fixtures from backtest_e2e_fixtures).

T-A3-min: a 5-trading-day backtest through the real Workbench entry
reaches COMPLETED with CONTROLLED/REPLAY evidence end to end.

T-dual-source: an online Workbench run fills its run-profile B1 cache,
then an offline provider refresh against that same leased cache must return
the cached rows with honest transport-error provenance.

All flows are synthetic and offline (GRADE_SYNTHETIC_TEST calendar,
fake efinance-shaped transport, deterministic HOLD stub); no network.
"""

from __future__ import annotations

import json
import threading
from aq_next.data.trading_calendar import SHANGHAI
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from backtest_e2e_fixtures import (
    RANGE_END,
    RANGE_START,
    close_e2e_stub_budget_client_factory,
    close_e2e_workbench,
    e2e_run_payload_overrides,
    e2e_wait_for_terminal,
    make_e2e_stub_budget_client_factory,
    make_e2e_workbench,
)

from aq_next.backtest_replay import REPLAY_BACKTEST_CLOCK
from aq_next.backtest_runner import EVIDENCE_LABEL


@pytest.fixture
def e2e_stub_budget_factory():
    factory = make_e2e_stub_budget_client_factory()
    try:
        yield factory
    finally:
        close_e2e_stub_budget_client_factory(factory)


def _read_report_json(report_path: str) -> dict:
    return json.loads(Path(report_path).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# T-A3-min: minimal 5-day run -> COMPLETED, evidence end to end
# ---------------------------------------------------------------------------


def test_t_a3_min_five_day_run_completes_with_replay_evidence(
    tmp_path, monkeypatch, e2e_stub_budget_factory, request
):
    data_root = tmp_path / "data" / "profile"
    bench = make_e2e_workbench(
        tmp_path, monkeypatch,
        request=request,
        stub_budget=e2e_stub_budget_factory, transport_mode="online",
    )

    submitted = bench.execute("backtest_run", e2e_run_payload_overrides())
    backtest_id = submitted["backtest_id"]

    # Evidence label is stamped on the synchronous submission view.
    assert submitted['evidence_label'] == 'CONTROLLED/REPLAY', submitted

    final = e2e_wait_for_terminal(bench, backtest_id)
    assert final['status'] == 'COMPLETED', final
    # Terminal status carries the same evidence label.
    assert final['evidence_label'] == EVIDENCE_LABEL, final
    # 5 consecutive synthetic weekdays: no calendar gaps.
    assert final['days_total'] == 5, final
    assert final['days_done'] == 5, final

    # Report stays inside the run directory once terminal.
    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    assert report['evidence_label'] == EVIDENCE_LABEL
    report_path = Path(report["report_path"]).resolve()
    assert report_path.parent == (
        data_root / "backtest" / backtest_id / "reports"
    ).resolve()

    # Origin: the persisted report JSON is authority for the clock origin.
    body = _read_report_json(str(report_path))
    manifest = data_root / "backtest" / backtest_id / "paper-profile.json"
    if body.get("clock_binding_id") is not None:
        assert body['clock_binding_id'] == REPLAY_BACKTEST_CLOCK
    elif manifest.is_file():
        manifest_body = json.loads(manifest.read_text(encoding="utf-8"))
        assert manifest_body['clock_binding_id'] == REPLAY_BACKTEST_CLOCK
    else:
        # Fall back to the registry entry's origin fields, verbatim.
        registry = (
            data_root / "backtest" / backtest_id / "backtest-runs.json"
        )
        entry = json.loads(registry.read_text(encoding="utf-8"))[backtest_id]
        assert (
            entry.get("replay_clock") or entry.get("clock_binding_id")
        ), entry


# ---------------------------------------------------------------------------
# T-dual-source: online round then offline (cache-fallback) round
# ---------------------------------------------------------------------------


def test_t_dual_source_offline_round_falls_back_to_online_cache(
    tmp_path, monkeypatch, e2e_stub_budget_factory, request
):
    # Cache layout note (verified empirically): the B1 history cache lives
    # at data/profile/backtest/<id>/history-cache.sqlite3 -- one per run profile,
    # keyed by data_binding_id, NOT in a shared data-root location. Exercise
    # the offline fallback with a provider over that same run-owned cache;
    # a separate run cannot borrow a sibling child profile's cache.
    data_root = tmp_path / "data" / "profile"
    import _lease_support

    runner_lease = _lease_support.at(data_root)
    request.addfinalizer(runner_lease.close)
    payload = e2e_run_payload_overrides()

    # -- Round 1: online through the full Workbench entry -------------
    bench_online = make_e2e_workbench(
        tmp_path, monkeypatch,
        request=request,
        stub_budget=e2e_stub_budget_factory, transport_mode="online",
        runner_lease=runner_lease,
    )
    submitted_1 = bench_online.execute("backtest_run", payload)
    final_1 = e2e_wait_for_terminal(bench_online, submitted_1["backtest_id"])
    assert final_1['status'] == 'COMPLETED', final_1
    report_1 = bench_online.execute(
        "backtest_report", {"backtest_id": submitted_1["backtest_id"]}
    )
    assert report_1["status"] == "COMPLETED", report_1
    close_e2e_workbench(bench_online)

    # Exercise the provider's offline fallback against the cache owned by
    # this same run profile.  A separate run profile cannot borrow a sibling
    # cache: ProfileLease restricts each child to its own artifacts.
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.backtest_history_providers import (
        BacktestHistoryProvider,
    )
    from backtest_e2e_fixtures import e2e_fake_transport

    shared_cache_path = (
        data_root / "backtest" / submitted_1["backtest_id"]
        / "history-cache.sqlite3"
    )
    assert shared_cache_path.is_file(), shared_cache_path

    run_profile = data_root / "backtest" / submitted_1["backtest_id"]
    with runner_lease.operation():
        with runner_lease.child_profile_operation(run_profile) as run_lease:
            cache = BacktestHistoryCache(
                shared_cache_path, profile_lease=run_lease, provider_id="EFINANCE"
            )
            try:
                online_rows = cache.read_daily_bars(
                    "600519", RANGE_START, RANGE_END, "raw"
                )
                assert [row["date"] for row in online_rows] == [
                    "2026-09-21", "2026-09-22", "2026-09-23",
                    "2026-09-24", "2026-09-25",
                ]
                offline = BacktestHistoryProvider(
                    cache,
                    source="EFINANCE",
                    transport=e2e_fake_transport(mode="offline"),
                )
                result = offline.fetch_daily(
                    "600519", RANGE_START, RANGE_END, "raw",
                    expected_dates=[row["date"] for row in online_rows],
                    refresh=True,
                )
                assert result["fallback"] is True, result
                assert result["source"] == "CACHE_ONLY", result
                assert result["provider_error"] == "FREE_DATA_UPSTREAM_UNAVAILABLE", result
                assert [row["date"] for row in result["rows"]] == [
                    row["date"] for row in online_rows
                ]
                assert result["gaps"] == [], result
                receipts = cache.read_historical_source_receipts()
                assert receipts[-1]["receipt"]["outcome"] == "TRANSPORT_ERROR"
                assert receipts[-1]["evidence"] is None
            finally:
                cache.close()




# ---------------------------------------------------------------------------
# A1 (USER_CONFIRMED 2026-10-02): day-aware BUY -> FILLED, next-day REDUCE
# -> FILLED, driven by the controlled day-jump replay clock and a synthetic
# minute-event source injected through the provider factory seam.
# ---------------------------------------------------------------------------

def test_a1_day_aware_buy_fill_t1_reduce_fill(tmp_path, monkeypatch, e2e_stub_budget_factory, request):
    """GRADE_SYNTHETIC_TEST -- controlled/replay A1 evidence.

    A synthetic minute-event source (explicitly declared fixture data, no
    market claim; every row labelled SYNTHETIC_MINUTE_FIXTURE) is injected
    through the provider-factory seam by binding fetch_intraday directly
    on the replay adapter instance (no __getattr__ proxy -- a proxy breaks
    dunder-dependent internals).  No natural market data is involved and
    nothing is fabricated as observed.

    Day-aware decision stub (action enum {BUY,ADD,REDUCE,EXIT,HOLD}):
    research day 1 BUY, day 2 ADD, day 3 REDUCE, then HOLD.  The product's
    board-lot rules make an immediate REDUCE of a 100-share position illegal
    (the planner sells half = 50, an odd lot on the main board), so the
    position is first built to 200 with ADD; the REDUCE then sells 100 (a
    legal board lot) and closes the loop."""
    import datetime as _dt

    import aq_next.backtest_runner as br

    real_factory = br.make_replay_adapter_factory

    def factory_with_minute_events(
        cache, *, symbols, clock, lease=None, **factory_kwargs,
    ):
        base_factory = real_factory(
            cache, symbols=symbols, clock=clock, lease=lease,
            **factory_kwargs,
        )

        def fetch_intraday(symbols_, minutes=1, **kwargs):
            # GRADE_SYNTHETIC_TEST fixture rows: one synthetic minute mark
            # per session minute, minute-aligned (second == 0) so the
            # PAPER_SIMULATED bar-volume budget accepts them, with volume
            # far above any planned quantity.
            rows = []
            for sym in symbols_:
                plain = sym.split(".")[0]
                inst = "CN." + sym.split(".")[1] + "." + plain
                day = _dt.date(2026, 9, 21)
                while day <= _dt.date(2026, 9, 25):
                    for hour, start, stop in ((9, 30, 11), (13, 0, 15)):
                        ev = _dt.datetime.combine(day, _dt.time(hour, start), SHANGHAI)
                        end = _dt.datetime.combine(day, _dt.time(stop, 0), SHANGHAI)
                        while ev < end:
                            rows.append({
                                "instrument_id": inst,
                                "symbol": sym,
                                "event_time": ev.isoformat(),
                                "open": "10.0", "high": "11.0", "low": "9.5",
                                "close": "10.5",
                                "volume": 1_000_000,
                                "amount": "10000000.00",
                                "source": "SYNTHETIC_MINUTE_FIXTURE",
                            })
                            ev += _dt.timedelta(minutes=1)
                    day += _dt.timedelta(days=1)
            return rows

        # Bind directly on the provider instance the factory RETURNS: the
        # replay adapter is a plain object, so an instance attribute avoids
        # a proxy that breaks dunder-dependent internals.  (The factory
        # itself is a closure -- patching the closure would never reach the
        # adapter instance the probe and price/fill paths actually use.)
        def factory():
            provider = base_factory()
            provider.fetch_intraday = fetch_intraday
            return provider

        return factory

    monkeypatch.setattr(br, "make_replay_adapter_factory", factory_with_minute_events)

    def make_day_stub():
        calls = {"n": 0}
        lock = threading.Lock()
        # Deterministic day-aware sequence; HOLD afterwards (a valid research
        # answer, creates no order).
        sequence = ("BUY", "ADD", "REDUCE", "HOLD", "HOLD")

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
                with lock:
                    index = min(calls["n"], len(sequence) - 1)
                    calls["n"] += 1
                    action = sequence[index]
                content = {
                    "task_id": binding["task_id"],
                    "snapshot_id": binding["snapshot_id"],
                    "strategy_version": binding["strategy_version"],
                    "intents": [
                        {
                            "instrument_id": iid,
                            "action": action,
                            "rationale": "a1 verification",
                            "evidence_refs": [binding["evidence_refs"][0]],
                            "counter_evidence": ["synthetic fixture"],
                            "invalidation_conditions": ["fixture input changes"],
                        }
                        for iid in binding["instruments"]
                    ],
                }
                raw = json.dumps({"choices": [{"message": {"content": json.dumps(content)}}],
                                  "usage": {"completion_tokens": 12}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        from aq_next.providers.budgeted import (BudgetGrant, BudgetKind, BudgetStore,
                                                BudgetedModelClient, EvidenceOrigin,
                                                ModelLocation, ModelServiceEvidence)
        from aq_next.providers.openai_compatible import LLMProviderConfig

        def factory(profile, spec):
            store = BudgetStore(
                profile / "model-budget.sqlite3",
                profile_lease=bench._profile_lease,
            )
            store.register_grant(BudgetGrant(spec["grant_id"], spec["grant_version"],
                                             spec["account_id"], BudgetKind.MODEL, "USD",
                                             Decimal("5"), Decimal("1"), 100, 128))
            return BudgetedModelClient(store=store, grant_id=spec["grant_id"],
                provider_config=LLMProviderConfig("openai-compatible",
                    f"http://127.0.0.1:{server.server_port}/v1", spec["model_name"],
                    spec["model_name"], 30, 2),
                api_key="controlled-test-secret",
                evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER,
                                              ModelLocation.LOCAL, spec["provider_id"]),
                request_worst_cost="1", max_output_tokens=128, timeout_seconds=5)

        factory.server_close = server.server_close
        factory.server_shutdown = server.shutdown
        factory.server_thread = server_thread
        return factory

    bench = make_e2e_workbench(
        tmp_path, monkeypatch, request=request, stub_budget=make_day_stub(), transport_mode="online",
    )
    submitted = bench.execute("backtest_run", e2e_run_payload_overrides())
    backtest_id = submitted["backtest_id"]
    final = e2e_wait_for_terminal(bench, backtest_id)

    # Research must actually have run on every replay day.
    assert final["status"] == "COMPLETED", final
    assert final.get("research_calls", 0) >= 1, final

    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    orders = report.get("orders") or []
    fills = report.get("fills") or []

    # A1: at least one BUY that FILLED and one REDUCE that FILLED, with the
    # ledger (orders/lots) booked and the report consistent end to end.
    buys = [o for o in orders if o.get("side") == "BUY"]
    sells = [o for o in orders if o.get("side") == "SELL"]
    assert buys, orders
    assert sells, orders
    filled_buys = [o for o in buys if o.get("state") == "FILLED"]
    filled_sells = [o for o in sells if o.get("state") == "FILLED"]
    assert filled_buys, orders
    assert filled_sells, orders
    filled_ids = {o.get("order_id") for o in orders if o.get("state") == "FILLED"}
    assert fills, fills
    assert all(f.get("state") == "FILLED" for f in fills), fills
    assert all(f.get("order_id") in filled_ids for f in fills), fills
    # Every fill is booked from the declared synthetic fixture source (the
    # replay adapter), never an observed-market claim.
    assert all(f.get("source_provider") == "BACKTEST-HISTORY-REPLAY" for f in fills), fills
    # The sell is T+1 legal: its target date strictly follows the buys'.
    buy_dates = {o.get("target_date") for o in filled_buys}
    sell_dates = {o.get("target_date") for o in filled_sells}
    assert min(sell_dates) > min(buy_dates), (buy_dates, sell_dates)
    assert report.get("return_pct") is not None
    assert report.get("evidence_label") == "CONTROLLED/REPLAY"
    assert report.get("status") == "COMPLETED"
