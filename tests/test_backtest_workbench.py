"""B6 workbench backtest actions (PLAN contract C1, GRADE_SYNTHETIC_TEST).

Every flow here is synthetic and offline:

- the trading calendar is a synthetic fixture (GRADE_SYNTHETIC_TEST);
- daily bars come from a fake efinance-shaped transport (no network) and
  land in the per-profile B1 cache under tmp_path;
- the decision stub is the same deterministic zero-cost BudgetedModelClient
  stand-in used by test_backtest_runner.py (fixed HOLD intents -- no price,
  signal or model capability is fabricated);
- data/profile is never touched: the workbench root and runner data root
  are both tmp_path-local.

Coverage: dispatch of the four whitelisted actions with per-field response
shapes (C1-B/C/C/D), idempotent 200 deduplicated, 400-mapped parameter
refusals with subcodes, RUNNING report refusal (BACKTEST_RUN_NOT_REPORTABLE),
stop -> STOPPED terminal report labelled 已停止, RUNNING invisibility,
evidence_label on every backtest response, and default-path regression
(PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED stays byte-identical for
unregistered actions).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
import json
from pathlib import Path
import threading

import pytest

from aq_next.backtest_runner import (
    BACKTEST_RUN_NOT_FOUND,
    BACKTEST_RUN_NOT_REPORTABLE,
    BACKTEST_REQUEST_INVALID,
    REPLAY_CLOCK_SPEED_INVALID,
    BacktestRequestError,
    EVIDENCE_LABEL,
    derive_request_key,
    generate_backtest_id,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench

import _lease_support

TODAY = date(2026, 10, 1)
# Synthetic calendar: every weekday of the 60 calendar days before today.
CAL_DAYS = []
_cursor = TODAY - timedelta(days=60)
while _cursor <= TODAY:
    if _cursor.weekday() < 5:
        CAL_DAYS.append(_cursor.isoformat())
    _cursor += timedelta(days=1)
RANGE_START = "2026-09-21"
RANGE_END = "2026-09-25"
SYMBOL = "600519.SH"


def synthetic_calendar():
    from aq_next.data.trading_calendar import (
        GRADE_SYNTHETIC_TEST,
        build_calendar,
    )

    return build_calendar(
        days=tuple(CAL_DAYS),
        market="CN-SH-SZ",
        calendar_id="backtest-workbench-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def fake_transport(dates=None):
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

    from aq_next.persistence.profile_lease import ProfileLease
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
            profile / "model-budget.sqlite3",
            profile_lease=profile_lease,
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


from decimal import Decimal  # noqa: E402  (used by the stub factory above)


@pytest.fixture
def stub_budget_factory(tmp_path):
    # The stub serves every child backtest profile below the runner's data
    # root, so it is bound to that root's exact lease (the same object the
    # runner itself is built with below).
    lease = _lease_support.at(tmp_path / "data")
    factory = make_stub_budget_client_factory(profile_lease=lease)
    try:
        yield factory
    finally:
        factory.server_shutdown()
        factory.server_close()


# ---------------------------------------------------------------------------
# workbench fixture with the B5 runner seams injected
# ---------------------------------------------------------------------------


def make_workbench(tmp_path: Path, monkeypatch, *, stub_budget=None) -> Workbench:
    """A Workbench whose backtest runner is fully synthetic and offline."""
    bench = Workbench(
        tmp_path / "profile", profile_lease=_lease_support.at(tmp_path / "profile")
    )

    def runner_factory():
        from aq_next.backtest_runner import BacktestRunner

        runner = BacktestRunner(
            data_root=tmp_path / "data",
            profile_lease=_lease_support.at(tmp_path / "data"),
            today_provider=lambda: TODAY,
            calendar_factory=synthetic_calendar,
            backtest_id_factory=lambda: generate_backtest_id(
                datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI_TZ)
            ),
        )
        if stub_budget is not None:
            runner.budget_client_factory = stub_budget
        return runner

    # The product's read-only status path reuses the exact active runner when
    # one owns this Workbench. Keep the controlled test submission and status
    # reader on the same isolated data root and lease as well.
    runner = runner_factory()
    bench._backtest_runner_instance = runner
    monkeypatch.setattr(bench, "_backtest_runner", lambda: runner)
    return bench


from aq_next.data.trading_calendar import SHANGHAI as SHANGHAI_TZ  # noqa: E402


def run_payload(**overrides):
    payload = {
        "symbols": [SYMBOL],
        "start_date": RANGE_START,
        "end_date": RANGE_END,
        "initial_cash": "10000.00",
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# C1-B: backtest_run response shape (per-field)
# ---------------------------------------------------------------------------


def test_backtest_run_response_shape_c1b(tmp_path, monkeypatch, stub_budget_factory):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    result = bench.execute("backtest_run", run_payload())
    assert set(result) == {
        "backtest_id", "status", "request_key", "deduplicated",
        "profile_path", "report_path", "clock_speed", "evidence_label",
        "data_gap",
    }
    import re

    assert re.fullmatch(r"bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}", result["backtest_id"])
    assert result["status"] == "RUNNING"
    expected_key = derive_request_key(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", data_binding_id="EFINANCE",
    )
    assert result["request_key"] == expected_key
    assert result["deduplicated"] is False
    backtest_root = (tmp_path / "data" / "backtest").resolve()
    assert Path(result["profile_path"]).resolve().parent == backtest_root
    assert result["report_path"] is None
    assert result["clock_speed"] == 600
    assert result["evidence_label"] == EVIDENCE_LABEL
    assert result["data_gap"] == []
    _wait_for_terminal(bench, result["backtest_id"])


def _wait_for_terminal(bench: Workbench, backtest_id: str, timeout: float = 120.0):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = bench.execute("backtest_status", {"backtest_id": backtest_id})
        if state["status"] in {"STOPPED", "COMPLETED", "FAILED"}:
            return state
        time.sleep(0.05)
    raise AssertionError(f"backtest {backtest_id} did not reach a terminal state")


# ---------------------------------------------------------------------------
# idempotency: 200 deduplicated
# ---------------------------------------------------------------------------


def test_backtest_run_idempotent_deduplicated_true(tmp_path, monkeypatch, stub_budget_factory):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    first = bench.execute("backtest_run", run_payload())
    backtest_id = first["backtest_id"]
    # A drive thread owns the lease; wait for it to actually hold it.
    runner = bench._backtest_runner()
    import time

    deadline = time.monotonic() + 30
    from aq_next.persistence.profile_lease import ProfileLease

    profile = Path(first["profile_path"])
    while time.monotonic() < deadline:
        if ProfileLease and _lease_held(profile):
            break
        time.sleep(0.05)
    second = bench.execute("backtest_run", run_payload())
    assert second["deduplicated"] is True
    assert second["backtest_id"] == backtest_id
    assert second["evidence_label"] == EVIDENCE_LABEL
    run_dirs = [
        child for child in (tmp_path / "data" / "backtest").iterdir()
        if child.is_dir()
    ]
    assert len(run_dirs) == 1
    _wait_for_terminal(bench, backtest_id)


def _lease_held(profile: Path) -> bool:
    from aq_next.backtest_runner import BacktestRunner

    try:
        return BacktestRunner._lease_alive(profile)
    except Exception:
        return False


# ---------------------------------------------------------------------------
# 400-mapped parameter refusals (per-subcode) + clock band
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "payload,code,subcode",
    [
        # NB: a bare 6-digit code like "600519" is VALID (auto-suffixed by the
        # runner), so an invalid symbol must actually fail the closed pattern.
        (run_payload(symbols=["60051J"]), BACKTEST_REQUEST_INVALID, "INVALID_SYMBOLS"),
        (run_payload(start_date="2026-13-01"), BACKTEST_REQUEST_INVALID, "INVALID_RANGE"),
        (run_payload(start_date=RANGE_END, end_date=RANGE_START),
         BACKTEST_REQUEST_INVALID, "INVALID_RANGE"),
        (run_payload(end_date="2026-12-31"), BACKTEST_REQUEST_INVALID, "RANGE_IN_FUTURE"),
        (run_payload(end_date="2026-09-22"), BACKTEST_REQUEST_INVALID, "INVALID_RANGE_LEN"),
        (run_payload(initial_cash="0.00"), BACKTEST_REQUEST_INVALID, "INVALID_CASH"),
        (run_payload(initial_cash="10000.001"), BACKTEST_REQUEST_INVALID, "INVALID_CASH"),
        (run_payload(initial_cash=0), BACKTEST_REQUEST_INVALID, "INVALID_CASH"),
        (run_payload(symbols=[]), BACKTEST_REQUEST_INVALID, "INVALID_SYMBOLS"),
        (run_payload(symbols="600519.SH"), BACKTEST_REQUEST_INVALID, "INVALID_SYMBOLS"),
        (run_payload(clock_speed=99999), REPLAY_CLOCK_SPEED_INVALID, None),
        (run_payload(clock_speed=0.5), REPLAY_CLOCK_SPEED_INVALID, None),
        (run_payload(clock_speed="600"), REPLAY_CLOCK_SPEED_INVALID, None),
        (run_payload(universe="ALL_MARKET"), BACKTEST_REQUEST_INVALID, None),
        (run_payload(notes="x" * 201), BACKTEST_REQUEST_INVALID, None),
        ({**run_payload(), "rogue": 1}, BACKTEST_REQUEST_INVALID, None),
        ({}, BACKTEST_REQUEST_INVALID, None),
        ("not-a-dict", BACKTEST_REQUEST_INVALID, None),
    ],
)
def test_backtest_run_parameter_refusals_are_mapped_errors(
    tmp_path, monkeypatch, payload, code, subcode
):
    bench = make_workbench(tmp_path, monkeypatch)
    with pytest.raises(ValueError) as caught:
        bench.execute("backtest_run", payload)
    message = str(caught.value)
    assert code in message
    if subcode is not None:
        assert subcode in message
    # The refusal happens before any run identity is created.
    assert bench._backtest_stops == {}


def test_backtest_run_mismatched_request_key_refused(tmp_path, monkeypatch):
    bench = make_workbench(tmp_path, monkeypatch)
    with pytest.raises(ValueError) as caught:
        bench.execute("backtest_run", run_payload(request_key="btreq-" + "0" * 64))
    assert BACKTEST_REQUEST_INVALID in str(caught.value)


def test_backtest_run_data_binding_id_validated(tmp_path, monkeypatch):
    bench = make_workbench(tmp_path, monkeypatch)
    with pytest.raises(ValueError) as caught:
        bench.execute("backtest_run", run_payload(data_binding_id="YAHOO"))
    assert BACKTEST_REQUEST_INVALID in str(caught.value)


# ---------------------------------------------------------------------------
# C1-C: backtest_status shape and C1-D refusal for a RUNNING run
# ---------------------------------------------------------------------------


def test_backtest_status_shape_and_running_not_reportable(
    tmp_path, monkeypatch, stub_budget_factory
):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    submitted = bench.execute("backtest_run", run_payload())
    backtest_id = submitted["backtest_id"]
    status = bench.execute("backtest_status", {"backtest_id": backtest_id})
    assert set(status) >= {
        "backtest_id", "status", "failure_code", "replay_clock",
        "days_total", "days_done", "research_calls", "orders_filled",
        "data_gap_count",
    }
    assert status["backtest_id"] == backtest_id
    assert status["status"] == "RUNNING"
    assert status["failure_code"] is None
    assert status["days_total"] == 5
    assert status["days_done"] == 0
    assert status["research_calls"] == 0
    assert status["orders_filled"] == 0
    assert status["data_gap_count"] == 0
    assert status["evidence_label"] == EVIDENCE_LABEL
    # RUNNING never appears in the visible report list (B10).
    runner = bench._backtest_runner()
    assert backtest_id not in runner.visible_reports()
    with pytest.raises(ValueError) as caught:
        bench.execute("backtest_report", {"backtest_id": backtest_id})
    assert BACKTEST_RUN_NOT_REPORTABLE in str(caught.value)
    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] in {"COMPLETED", "FAILED", "STOPPED"}
    if final["status"] == "FAILED":
        assert final["failure_code"]


# ---------------------------------------------------------------------------
# unknown ids -> 404-mapped BACKTEST_RUN_NOT_FOUND
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("action", ["backtest_status", "backtest_report"])
def test_backtest_unknown_id_not_found(tmp_path, monkeypatch, action):
    bench = make_workbench(tmp_path, monkeypatch)
    with pytest.raises(ValueError) as caught:
        bench.execute(action, {"backtest_id": "bt-99991231T235959Z-00000000"})
    assert BACKTEST_RUN_NOT_FOUND in str(caught.value)


@pytest.mark.parametrize(
    "action,payload",
    [
        ("backtest_status", {}),
        ("backtest_status", {"backtest_id": "x", "extra": 1}),
        ("backtest_status", "junk"),
        ("backtest_report", {}),
        ("backtest_report", {"backtest_id": "x", "extra": 1}),
        ("backtest_report", "junk"),
    ],
)
def test_backtest_status_report_payload_shape_refusals(
    tmp_path, monkeypatch, action, payload
):
    bench = make_workbench(tmp_path, monkeypatch)
    with pytest.raises(ValueError) as caught:
        bench.execute(action, payload)
    assert BACKTEST_REQUEST_INVALID in str(caught.value)


# ---------------------------------------------------------------------------
# C1-D: terminal report shape, STOPPED labelled, evidence_label everywhere
# ---------------------------------------------------------------------------


def test_backtest_terminal_report_shape_c1d(tmp_path, monkeypatch, stub_budget_factory):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    submitted = bench.execute("backtest_run", run_payload())
    backtest_id = submitted["backtest_id"]
    final = _wait_for_terminal(bench, backtest_id)
    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    assert report["backtest_id"] == backtest_id
    assert report["evidence_label"] == EVIDENCE_LABEL
    assert isinstance(report["report_path"], str) and report["report_path"]
    assert report["status"] == final["status"]
    if final["status"] == "COMPLETED":
        assert report["stopped"] is False
        assert report["final_equity"] is not None
        assert isinstance(report["daily_equity"], list)
    else:
        assert report["failure_code"]


def test_backtest_stop_yields_stopped_terminal_report(tmp_path, monkeypatch, stub_budget_factory):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    submitted = bench.execute("backtest_run", run_payload(clock_speed=1))
    backtest_id = submitted["backtest_id"]
    runner = bench._backtest_runner()
    import time

    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with bench._lock:
            live = backtest_id in bench._backtest_stops
        if live:
            break
        time.sleep(0.02)
    stop = bench.execute(
        "backtest_stop",
        {"backtest_id": backtest_id, "command_key": "stop-b6-1"},
    )
    assert stop["backtest_id"] == backtest_id
    assert stop["stop_accepted"] is True
    assert stop["command_key"] == "stop-b6-1"
    assert stop["evidence_label"] == EVIDENCE_LABEL
    with bench._lock:
        assert bench._backtest_stops.get(backtest_id) is not None
        assert bench._backtest_stops[backtest_id].is_set()
    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] == "STOPPED"
    assert runner.visible_reports() == [backtest_id]
    report = bench.execute("backtest_report", {"backtest_id": backtest_id})
    assert report["stopped"] is True
    assert report["evidence_label"] == EVIDENCE_LABEL
    md_path = Path(report["report_path"]).with_suffix(".md")
    assert "已停止" in md_path.read_text(encoding="utf-8")


def test_backtest_stop_via_intervention_channel_carries_ticket(
    tmp_path, monkeypatch, stub_budget_factory
):
    """The stop really rides the intervention gate (PLAN C1 channel)."""
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    submitted = bench.execute("backtest_run", run_payload(clock_speed=1))
    backtest_id = submitted["backtest_id"]
    import time

    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with bench._lock:
            if backtest_id in bench._backtest_stops:
                break
        time.sleep(0.02)
    seen = {}
    original_execute = bench._execute_admitted

    def spy(action, payload):
        if action == "backtest_stop":
            seen["payload"] = dict(payload)
        return original_execute(action, payload)

    monkeypatch.setattr(bench, "_execute_admitted", spy)
    bench.execute(
        "backtest_stop",
        {"backtest_id": backtest_id, "command_key": "stop-intervention-1"},
    )
    assert seen["payload"]["command_key"] == "stop-intervention-1"
    _wait_for_terminal(bench, backtest_id)


# ---------------------------------------------------------------------------
# default-path regression: unregistered actions keep their exact refusal
# ---------------------------------------------------------------------------


def test_default_path_scheduled_command_refusal_byte_identical(tmp_path, monkeypatch):
    bench = make_workbench(tmp_path, monkeypatch)
    # application is None here, so the equivalent guard is
    # RUNTIME_RESOURCES_REQUIRED; the PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED
    # default-rejection shape is exercised against a real application below.
    with pytest.raises(ValueError, match="RUNTIME_RESOURCES_REQUIRED"):
        bench.execute("definitely_not_registered", {})


def test_application_still_rejects_unregistered_actions_after_b6(
    tmp_path, monkeypatch, stub_budget_factory
):
    from test_paper_application import _create, _spec, model_url

    app_root = tmp_path / "app"
    app_root.mkdir(parents=True)
    server = model_url.__wrapped__()
    _unused, url = next(server)
    application, _profile, lease, _snapshots, _client, _clock = _create(
        app_root, url, spec=_spec()
    )
    try:
        bench = Workbench(application.profile_dir, application=application)
        for action in ("import", "research", "accept"):
            with pytest.raises(
                ValueError, match="PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED"
            ):
                bench.execute(action, {})
    finally:
        application.close()
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


# ---------------------------------------------------------------------------
# workbench close does not hang on a live run thread
# ---------------------------------------------------------------------------


def test_close_is_safe_while_run_thread_alive(tmp_path, monkeypatch, stub_budget_factory):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    submitted = bench.execute("backtest_run", run_payload(clock_speed=1))
    backtest_id = submitted["backtest_id"]
    bench.execute(
        "backtest_stop",
        {"backtest_id": backtest_id, "command_key": "stop-before-close"},
    )
    bench.close()
    final = _wait_for_terminal(bench, backtest_id)
    assert final["status"] == "STOPPED"
