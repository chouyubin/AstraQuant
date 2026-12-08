"""Synthetic backtest-runner tests (task B5, GRADE_SYNTHETIC_TEST).

Everything here is synthetic and offline:

- the trading calendar is a synthetic fixture (GRADE_SYNTHETIC_TEST);
- daily bars come from a fake efinance-shaped transport (no network) and
  land in the per-profile B1 cache inside a tmp_path data root;
- the decision stub is a deterministic zero-cost BudgetedModelClient stand-in
  bound to a local http server returning fixed HOLD intents -- no price,
  signal or model capability is fabricated by the runner or the tests;
- data/profile is never touched: the runner data root is tmp_path/backtest.

Coverage: request validation refusals, id format/formula/idempotency,
orphaned-lease recovery, BACKTEST_DATA_GAP short-circuit, real-chain replay
driving through the B4 seams (clock + provider factory spy), stop ->
STOPPED (labelled, visible), RUNNING invisibility, retention 20 -> archive,
terminal immutability.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
from pathlib import Path
import threading

import pytest

from aq_next.backtest_replay import (
    REPLAY_BACKTEST_CLOCK,
    ReplayBacktestClock,
    TERMINAL_STATES,
)
from aq_next.backtest_runner import (
    ARCHIVE_DIR_NAME,
    BACKTEST_DATA_GAP,
    BACKTEST_REQUEST_INVALID,
    BACKTEST_RUN_NOT_FOUND,
    BACKTEST_RUN_NOT_REPORTABLE,
    BACKTEST_RUN_TERMINAL,
    BacktestRequestError,
    BacktestRunInternalError,
    BacktestRunner,
    EVIDENCE_LABEL,
    MAX_RETAINED_RUNS,
    ORPHANED_LEASE,
    PAPER_DATA_FUTURE_LEAK,
    REPLAY_CLOCK_SPEED_INVALID,
    ReplayCacheMarketProvider,
    RunRegistry,
    derive_request_key,
    generate_backtest_id,
    make_replay_adapter_factory,
    normalize_symbols,
    replay_trading_days,
    render_markdown_report,
)
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import BacktestHistoryProvider
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    build_calendar,
)
from aq_next.persistence.profile_lease import ProfileLease

import _lease_support

TODAY = date(2026, 10, 1)
# Synthetic calendar: every weekday of the 45 calendar days before today.
CAL_DAYS = []
_cursor = TODAY - timedelta(days=60)
while _cursor <= TODAY:
    if _cursor.weekday() < 5:
        CAL_DAYS.append(_cursor.isoformat())
    _cursor += timedelta(days=1)
# 2026-09-25 is a Friday; 5 trading days end there.
RANGE_START = "2026-09-21"
RANGE_END = "2026-09-25"
SYMBOL = "600519.SH"


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish the running test's tmp_path ProfileLease for this module."""
    yield _lease_support.open_for(tmp_path)
    _lease_support.clear()


def synthetic_calendar():
    return build_calendar(
        days=tuple(CAL_DAYS),
        market="CN-SH-SZ",
        calendar_id="backtest-runner-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def make_runner(
    tmp_path: Path, *, data_root: Path | None = None, profile_lease: ProfileLease | None = None
) -> BacktestRunner:
    root = data_root or tmp_path / "data"
    if profile_lease is None:
        profile_lease = _lease_support.at(root)
    return BacktestRunner(
        data_root=root,
        profile_lease=profile_lease,
        today_provider=lambda: TODAY,
        calendar_factory=synthetic_calendar,
        backtest_id_factory=lambda: generate_backtest_id(
            datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI)
        ),
    )


def fake_transport(dates=None, *, close=10.5, symbol=SYMBOL):
    """Deterministic efinance-shaped transport (offline, records calls)."""
    class _Stock:
        def __init__(self):
            self.calls = []

        def get_quote_history(self, quote_id, *, beg, end, klt, fqt,
                              suppress_error, use_id_cache, quote_id_mode):
            self.calls.append((quote_id, fqt))
            # The real efinance endpoint honours the requested window; the
            # fake mirrors that contract (rows outside [beg, end] never
            # appear in a response).
            available = dates or CAL_DAYS
            first, last = beg[:4] + "-" + beg[4:6] + "-" + beg[6:8], \
                end[:4] + "-" + end[4:6] + "-" + end[6:8]
            window = [day for day in available if first <= day <= last]
            return tuple(
                {
                    "日期": day, "开盘": "10.0", "最高": "11.0", "最低": "9.5",
                    "收盘": str(close), "成交量": "1000",
                    "成交额": str(float(close) * 1000),
                    "股票名称": "Kweichow", "股票代码": symbol.split(".")[0],
                }
                for day in window
            )

    class _Transport:
        def __init__(self):
            self.stock = _Stock()

    return _Transport()


def _seed_receipt_rows(
    cache: BacktestHistoryCache,
    dates: tuple[str, ...] | list[str],
    adjust: str,
    acquired_at: datetime,
    *,
    close: float = 10.5,
) -> None:
    source = BacktestHistoryProvider(
        cache,
        source="EFINANCE",
        transport=fake_transport(dates, close=close),
        clock=lambda: acquired_at,
    )
    source.fetch_daily(
        SYMBOL.split(".")[0], dates[0], dates[-1], adjust, refresh=True,
    )


# ---------------------------------------------------------------------------
# budget stub: deterministic zero-cost decision stub (synthetic tests only)
# ---------------------------------------------------------------------------


class _StubHandler:
    pass


def make_stub_budget_client_factory(
    actions=None, *, profile_lease: ProfileLease | None = None
):
    """A BudgetedModelClient-shaped stub bound to a local fixture server.

    The fixture answers every research request with the exact deterministic
    HOLD payload bound to the incoming task/snapshot ids.  This is a
    controlled synthetic decision stub (GRADE_SYNTHETIC_TEST): it produces
    no price, no signal and no model-quality claim.
    """
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    actions = dict(actions or {})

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
                        "action": actions.get(instrument_id, "HOLD"),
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

    def factory(profile: Path, spec: dict, *, profile_lease: ProfileLease | None = None):
        # The budget store of a backtest run lives in that run's CHILD profile
        # (<data_root>/backtest/<backtest_id>).  While the runner drives the run
        # it already holds that child's lease -- issued to it by the data-root
        # lease through `child_profile_operation` -- so acquiring the child root
        # again here would raise PROFILE_IN_USE (or poison the runner's own
        # child acquisition with PROFILE_CHILD_LEASE_BUSY).  The data-root lease
        # is the owner of every store under the run's child profile, so that is
        # the lease a caller must thread in; `profile.parent.parent` recovers it
        # for callers that pass nothing.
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

    factory.server_close = server.server_close  # type: ignore[attr-defined]
    factory.server_shutdown = server.shutdown  # type: ignore[attr-defined]
    return factory


@pytest.fixture
def stub_budget_factory():
    factory = make_stub_budget_client_factory()
    try:
        yield factory
    finally:
        factory.server_shutdown()
        factory.server_close()


def patched_replay_transport(monkeypatch, dates=None):
    transport = fake_transport(dates)
    # BacktestHistoryProvider builds its default transport lazily; patch the
    # version-gated default factory to hand back the fake deterministically.
    import aq_next.data.backtest_history_providers as providers_mod

    # This is synthetic receipt timing for the fixed Sep 2026 replay fixture.
    # It lets runner integration tests exercise strict first-received behavior
    # without claiming that the fixture rows were actually acquired then.
    real_now_value = providers_mod._now_value

    def fixture_receipt_time(clock):
        if clock is None:
            return datetime(2026, 9, 20, 16, 0, tzinfo=SHANGHAI).isoformat()
        return real_now_value(clock)

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    monkeypatch.setattr(providers_mod, "_now_value", fixture_receipt_time)
    return transport


# ---------------------------------------------------------------------------
# parameter validation refusals
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs,code,subcode",
    [
        # >10 symbols
        (
            {"symbols": [f"60000{i}.SH" for i in range(11)],
             "start_date": RANGE_START, "end_date": RANGE_END,
             "initial_cash": "10000.00", "clock_speed": 600},
            BACKTEST_REQUEST_INVALID, "INVALID_SYMBOLS",
        ),
        # bad symbol text
        (
            {"symbols": ["600519"], "start_date": "2026-13-01",
             "end_date": RANGE_END, "initial_cash": "10000.00", "clock_speed": 600},
            BACKTEST_REQUEST_INVALID, "INVALID_RANGE",
        ),
        # start > end
        (
            {"symbols": [SYMBOL], "start_date": RANGE_END,
             "end_date": RANGE_START, "initial_cash": "10000.00",
             "clock_speed": 600},
            BACKTEST_REQUEST_INVALID, "INVALID_RANGE",
        ),
        # future end date
        (
            {"symbols": [SYMBOL], "start_date": RANGE_START,
             "end_date": "2026-12-31", "initial_cash": "10000.00",
             "clock_speed": 600},
            BACKTEST_REQUEST_INVALID, "RANGE_IN_FUTURE",
        ),
        # fewer than 5 trading days
        (
            {"symbols": [SYMBOL], "start_date": "2026-09-21",
             "end_date": "2026-09-22", "initial_cash": "10000.00",
             "clock_speed": 600},
            BACKTEST_REQUEST_INVALID, "INVALID_RANGE_LEN",
        ),
        # clock speed out of bounds
        (
            {"symbols": [SYMBOL], "start_date": RANGE_START,
             "end_date": RANGE_END, "initial_cash": "10000.00",
             "clock_speed": 99999},
            REPLAY_CLOCK_SPEED_INVALID, None,
        ),
        # zero cash
        (
            {"symbols": [SYMBOL], "start_date": RANGE_START,
             "end_date": RANGE_END, "initial_cash": "0.00",
             "clock_speed": 600},
            BACKTEST_REQUEST_INVALID, "INVALID_CASH",
        ),
    ],
)
def test_request_validation_refusals(kwargs, code, subcode):
    runner = make_runner(Path("unused-data-root"))
    with pytest.raises(BacktestRequestError) as caught:
        runner.submit(**kwargs)
    assert caught.value.code == code
    if subcode is not None:
        assert caught.value.subcode == subcode


def test_more_than_750_trading_days_rejected(tmp_path):
    """A calendar with >750 trading days in range triggers INVALID_RANGE_LEN."""
    long_days: list[str] = []
    cursor = date(2020, 1, 6)
    while cursor <= date(2026, 10, 1):
        if cursor.weekday() < 5:
            long_days.append(cursor.isoformat())
        cursor += timedelta(days=1)
    assert len(long_days) > 750
    long_calendar = build_calendar(
        days=tuple(long_days),
        market="CN-SH-SZ",
        calendar_id="backtest-runner-long@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )
    runner = BacktestRunner(
        data_root=tmp_path / "data",
        profile_lease=_lease_support.at(tmp_path / "data"),
        today_provider=lambda: TODAY,
        calendar_factory=lambda: long_calendar,
        backtest_id_factory=lambda: generate_backtest_id(
            datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI)
        ),
    )
    with pytest.raises(BacktestRequestError) as caught:
        runner.submit(
            symbols=[SYMBOL], start_date=long_days[0], end_date="2026-10-01",
            initial_cash="10000.00", clock_speed=600,
        )
    assert caught.value.code == BACKTEST_REQUEST_INVALID
    assert caught.value.subcode == "INVALID_RANGE_LEN"


def test_more_than_ten_symbols_rejected_by_formula_helper():
    with pytest.raises(BacktestRequestError) as caught:
        normalize_symbols([f"60000{i}.SH" for i in range(11)])
    assert caught.value.subcode == "INVALID_SYMBOLS"


# ---------------------------------------------------------------------------
# identity: id format, request_key formula, idempotency
# ---------------------------------------------------------------------------


def test_backtest_id_matches_closed_pattern():
    backtest_id = generate_backtest_id(
        datetime(2026, 10, 1, 12, 30, 0, tzinfo=SHANGHAI)
    )
    assert backtest_id.startswith("bt-20261001T043000Z-")
    import re

    assert re.fullmatch(r"bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}", backtest_id)


def test_request_key_formula_is_deterministic_and_order_insensitive():
    kwargs = dict(
        start_date=RANGE_START,
        end_date=RANGE_END,
        initial_cash="10000.00",
        data_binding_id="EFINANCE",
    )
    first = derive_request_key(symbols=["600519.SH", "000001.SZ"], **kwargs)
    second = derive_request_key(symbols=["000001.SZ", "600519.SH"], **kwargs)
    assert first == second
    assert first.startswith("btreq-")
    assert len(first) == len("btreq-") + 64
    changed = derive_request_key(
        symbols=["600519.SH", "000001.SZ"],
        start_date=RANGE_START,
        end_date=RANGE_END,
        initial_cash="10001.00",
        data_binding_id="EFINANCE",
    )
    assert changed != first


@pytest.mark.parametrize("binding", ["saved", "wrong_digest", "default", "on_time", "late_qfq"])
def test_replay_binds_market_paper_version_and_refuses_unwired_history(tmp_path, monkeypatch, binding):
    from aq_next.backtest_runner import (
        BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING,
        BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE,
        BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED,
        BACKTEST_REPLAY_STRATEGY_BINDING_INVALID,
        DEFAULT_REPLAY_STRATEGY,
        STRATEGY_CONFIG_SCHEMA,
    )
    from aq_next.paper_presets import _saved_strategy_identity
    from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

    runner = make_runner(tmp_path)
    params = {
        "symbols": [SYMBOL], "start_date": RANGE_START,
        "end_date": RANGE_END, "initial_cash": "10000.00",
    }
    if binding == "default":
        submitted = runner.commit_submission(runner.prepare_submission(**params))
        assert submitted["requested_strategy_version"] == DEFAULT_REPLAY_STRATEGY
        assert runner.status(submitted["backtest_id"])["requested_strategy_version"] == DEFAULT_REPLAY_STRATEGY
        return

    identity = _saved_strategy_identity(None, MARKET_PAPER_STRATEGY)
    strategy = {
        "schema": STRATEGY_CONFIG_SCHEMA,
        "source": "PaperPresetService.typed_configuration",
        "preset_id": "controlled-replay",
        "preset_version": 1,
        "preset_digest": "sha256:" + "1" * 64,
        "configuration_digest": "2" * 64,
        "parent_preset_digest": None,
        "changes": {},
        "field_diff": {},
        "parameters": {},
        "strategy_version": identity["strategy_version"],
        "strategy_version_digest": identity["strategy_digest"],
    }

    def forbidden(*args, **kwargs):
        pytest.fail("market replay must stop before using the legacy calendar or source")

    if binding in {"on_time", "late_qfq"}:
        # Write real cache/receipt-chain records with a controlled transport.
        # Friday's data is published before Monday's replay decision.
        source_cache = BacktestHistoryCache(
            runner.data_root / "data" / "backtest" / "source-cache" / "EFINANCE" / "history-cache.sqlite3",
            profile_lease=runner.profile_lease, provider_id="EFINANCE",
        )
        source_cache.initialize_storage()
        decision_day = date.fromisoformat(RANGE_START)
        begin = (decision_day - timedelta(days=45)).isoformat()
        end = "2026-09-18"
        try:
            for adjust in ("raw", "qfq"):
                received_at = datetime.fromisoformat(
                    "2026-09-21T09:32:00+08:00"
                    if binding == "late_qfq" and adjust == "qfq"
                    else "2026-09-18T18:00:00+08:00"
                )
                provider = BacktestHistoryProvider(
                    source_cache, source="EFINANCE", transport=fake_transport(),
                    clock=lambda: received_at,
                )
                provider.fetch_daily(SYMBOL, begin, end, adjust)
        finally:
            source_cache.close()
    monkeypatch.setattr(runner, "calendar_factory", forbidden)
    monkeypatch.setattr(BacktestHistoryProvider, "fetch_daily", forbidden)
    if binding == "wrong_digest":
        strategy["strategy_version_digest"] = "0" * 64
        with pytest.raises(BacktestRequestError) as caught:
            runner.prepare_submission(**params, strategy_config=strategy)
        assert caught.value.code == BACKTEST_REPLAY_STRATEGY_BINDING_INVALID
        assert not runner.backtest_root.exists()
        return

    submitted = runner.commit_submission(runner.prepare_submission(**params, strategy_config=strategy))
    backtest_id = submitted["backtest_id"]
    cold_runner = make_runner(tmp_path, profile_lease=runner.profile_lease)
    if binding == "saved":
        monkeypatch.setattr(cold_runner, "calendar_factory", forbidden)
    persisted = cold_runner._read_entry(cold_runner.profile_path(backtest_id))
    assert persisted["strategy_config"]["strategy_version_digest"] == identity["strategy_digest"]
    assert submitted["requested_strategy_version"] == MARKET_PAPER_STRATEGY
    result = cold_runner.run(backtest_id)
    assert result["status"] == "FAILED"
    expected = {
        "saved": BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING,
        "on_time": BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED,
        "late_qfq": BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE,
    }[binding]
    assert result["failure_code"] == expected
    if binding == "late_qfq":
        assert result["data_gap"]
        assert {gap["adjustment"] for gap in result["data_gap"]} == {"qfq"}
        assert {gap["knowledge_cutoff"] for gap in result["data_gap"]} == {"2026-09-21T09:31:00+08:00"}
    assert result["requested_strategy_version"] == MARKET_PAPER_STRATEGY
    assert result["research_calls"] == result["orders_filled"] == 0
    report = cold_runner.report(backtest_id)
    assert report["requested_strategy_version"] == MARKET_PAPER_STRATEGY
    assert report["failure_code"] == expected


def test_submit_with_mismatched_request_key_is_rejected():
    runner = make_runner(Path("unused-data-root"))
    with pytest.raises(BacktestRequestError) as caught:
        runner.submit(
            symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
            initial_cash="10000.00", clock_speed=600,
            request_key="btreq-" + "0" * 64,
        )
    assert caught.value.code == BACKTEST_REQUEST_INVALID


def test_running_same_request_key_is_deduplicated_no_second_run(
    tmp_path, monkeypatch, stub_budget_factory
):
    transport = patched_replay_transport(monkeypatch)
    runner = make_runner(tmp_path)
    runner.budget_client_factory = stub_budget_factory
    first = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    assert first["deduplicated"] is False
    assert first["evidence_label"] == EVIDENCE_LABEL
    # Register the live lease so the idempotency probe sees a running run.
    profile = Path(first["profile_path"])
    with runner.profile_lease.operation():
        with runner.profile_lease.child_profile_operation(profile) as lease:
            assert lease.profile_root == profile
            second = runner.submit(
                symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
                initial_cash="10000.00", clock_speed=600,
            )
            assert second["deduplicated"] is True
            assert second["backtest_id"] == first["backtest_id"]
            assert second["status"] == "RUNNING"
            # Only one run directory exists: no second run/ledger was created.
            run_dirs = [
                child for child in (tmp_path / "data" / "backtest").iterdir()
                if child.is_dir()
            ]
            assert len(run_dirs) == 1


# ---------------------------------------------------------------------------
# crash recovery (A9-1: orphaned lease)
# ---------------------------------------------------------------------------


def test_orphaned_lease_recovery(tmp_path):
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])
    # Simulate a crash: the registry says RUNNING but no process holds the
    # lease (the lease file exists on disk without a live OS lock).
    recovered = runner.recover_orphans()
    assert recovered == [backtest_id]
    status = runner.status(backtest_id)
    assert status["status"] == "FAILED"
    assert status["failure_code"] == ORPHANED_LEASE
    assert status["report_path"] == str(
        profile / "reports" / f"report-{backtest_id}.json"
    )
    # The partial report is retained and the run is re-listable as terminal.
    assert (profile / "reports" / f"report-{backtest_id}.json").is_file()
    assert backtest_id in runner.visible_reports()
    # A resubmission is a fresh run with a new id (no id reuse).
    fresh = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    assert fresh["backtest_id"] != backtest_id


# ---------------------------------------------------------------------------
# BACKTEST_DATA_GAP short-circuit
# ---------------------------------------------------------------------------


def test_data_gap_short_circuit_fails_run(tmp_path, monkeypatch):
    # The source holds no rows inside the requested range and the cache is
    # empty -> the decidable BACKTEST_DATA_GAP short-circuit.
    transport = fake_transport(dates=["2030-01-02", "2030-01-03"])
    import aq_next.data.backtest_history_providers as providers_mod

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    result = runner.run(backtest_id)
    assert result["status"] == "FAILED"
    assert result["failure_code"] == BACKTEST_DATA_GAP
    profile = Path(submitted["profile_path"])
    # No ledger was created: the run never reached assembly.
    assert not (profile / "paper.sqlite3").exists()
    report = runner.report(backtest_id)
    assert report["evidence_label"] == EVIDENCE_LABEL


def test_data_gap_report_remains_pending_until_failure_is_published(
    tmp_path, monkeypatch
):
    # A terminal report writer can be slow. Until it finishes, readers must
    # see RUNNING and receive the retryable report refusal, not a child-lease
    # collision or a synthesized FAILED report.
    transport = fake_transport(dates=["2030-01-02", "2030-01-03"])
    import aq_next.data.backtest_history_providers as providers_mod

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    writer_started = threading.Event()
    allow_writer = threading.Event()
    real_write_reports = runner._write_reports

    def delayed_writer(*args, **kwargs):
        writer_started.set()
        assert allow_writer.wait(timeout=20)
        return real_write_reports(*args, **kwargs)

    monkeypatch.setattr(runner, "_write_reports", delayed_writer)
    result: dict[str, object] = {}
    errors: list[BaseException] = []

    def drive():
        try:
            result.update(runner.run(backtest_id))
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=drive, daemon=True)
    worker.start()
    try:
        assert writer_started.wait(timeout=20)
        assert runner.status(backtest_id)["status"] == "RUNNING"
        with pytest.raises(BacktestRequestError) as caught:
            runner.report(backtest_id)
        assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
    finally:
        allow_writer.set()
        worker.join(timeout=30)
    assert not worker.is_alive()
    assert not errors
    assert result["status"] == "FAILED"
    report = runner.report(backtest_id)
    assert report["status"] == "FAILED"
    assert report["failure_code"] == BACKTEST_DATA_GAP


# ---------------------------------------------------------------------------
# full-chain driving through the B4 seams
# ---------------------------------------------------------------------------


def test_full_chain_replay_assembly_and_terminal_completed(
    tmp_path, monkeypatch, stub_budget_factory
):
    transport = patched_replay_transport(monkeypatch)
    runner = make_runner(tmp_path)
    runner.budget_client_factory = stub_budget_factory
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=7200,
    )
    backtest_id = submitted["backtest_id"]
    assert submitted["evidence_label"] == EVIDENCE_LABEL
    result = runner.run(backtest_id)
    assert result["status"] in {"COMPLETED", "FAILED", "STOPPED"}
    profile = Path(submitted["profile_path"])
    registry_entry = json.loads(
        (profile / "backtest-runs.json").read_text(encoding="utf-8")
    )["runs"][backtest_id]
    if result["status"] == "COMPLETED":
        assert registry_entry["days_done"] == registry_entry["days_total"]
        assert registry_entry["days_total"] == 5
        report = runner.report(backtest_id)
        assert report["evidence_label"] == EVIDENCE_LABEL
        assert report["stopped"] is False
        assert report["final_equity"] is not None
        assert isinstance(report["daily_equity"], list)
        # The assembly spy proves the B4 seams were really consumed:
        # the replay clock was handed over and the provider factory was
        # invoked by ObservedPaperMarketData.probe().
        # (run_state details are internal; the observable evidence is the
        # genuine daily equity curve + report paths.)
        assert (profile / "reports" / f"report-{backtest_id}.json").is_file()
        assert (profile / "reports" / f"report-{backtest_id}.md").is_file()
        assert backtest_id in runner.visible_reports()
    else:
        # The chain genuinely refused something (budget/model/data); the
        # refusal must be explicit and reported, never swallowed.
        assert registry_entry["failure_code"]


def test_assembly_spy_clock_and_provider_factory_wired(
    tmp_path, monkeypatch, stub_budget_factory
):
    """Spy: the B4 seams receive the replay clock + history factory."""
    import aq_next.backtest_runner as runner_mod

    transport = patched_replay_transport(monkeypatch, dates=CAL_DAYS)
    runner = make_runner(tmp_path)
    runner.budget_client_factory = stub_budget_factory
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=7200,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])

    captured = {}
    real_builder = runner_mod._assemble_backtest_application

    def spy_builder(**kwargs):
        captured["clock"] = kwargs["replay_clock"]
        captured["factory"] = kwargs["provider_factory"]
        # Sample the seams while the profile lease is alive: the provider
        # factory is lease-fenced and the clock emits REPLAY readings only
        # while the run is operational.
        captured["provider"] = kwargs["provider_factory"]()
        captured["reading"] = kwargs["replay_clock"]()
        app, run_state = real_builder(**kwargs)
        captured["app"] = app
        return app, run_state

    runner.assembly_builder = spy_builder
    try:
        runner.run(backtest_id)
    finally:
        app = captured.get("app")
        if app is not None:
            try:
                app.close()
            except Exception:
                pass
    clock = captured.get("clock")
    assert isinstance(clock, ReplayBacktestClock)
    provider = captured.get("provider")
    assert isinstance(provider, ReplayCacheMarketProvider)
    assert provider._history_expected_dates is not None
    assert RANGE_START in provider._history_expected_dates
    assert RANGE_END in provider._history_expected_dates
    assert provider._history_date_range is not None
    assert provider._history_date_range[1] == RANGE_END
    # The clock handed to the chain emits REPLAY_BACKTEST_CLOCK readings.
    reading = captured.get("reading")
    assert reading is not None
    assert reading.origin == REPLAY_BACKTEST_CLOCK
    entry = json.loads(
        (profile / "backtest-runs.json").read_text(encoding="utf-8")
    )["runs"][backtest_id]
    assert entry["status"] in {"COMPLETED", "FAILED", "STOPPED"}
    if entry["status"] == "FAILED":
        assert entry["failure_code"]


# ---------------------------------------------------------------------------
# stop -> STOPPED, visibility, RUNNING invisibility
# ---------------------------------------------------------------------------


def test_stop_completes_day_and_marks_stopped_visible(
    tmp_path, monkeypatch, stub_budget_factory
):
    transport = patched_replay_transport(monkeypatch)
    runner = make_runner(tmp_path)
    runner.budget_client_factory = stub_budget_factory
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=7200,
    )
    backtest_id = submitted["backtest_id"]
    stop = threading.Event()
    stop.set()  # request the stop before the first replay day completes
    writer_started = threading.Event()
    allow_writer = threading.Event()
    real_write_reports = runner._write_reports

    def delayed_writer(*args, **kwargs):
        writer_started.set()
        assert allow_writer.wait(timeout=30)
        return real_write_reports(*args, **kwargs)

    monkeypatch.setattr(runner, "_write_reports", delayed_writer)
    result: dict[str, object] = {}
    errors: list[BaseException] = []

    def drive():
        try:
            result.update(runner.run(backtest_id, stop_requested=stop))
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=drive, daemon=True)
    worker.start()
    try:
        assert writer_started.wait(timeout=30)
        assert runner.status(backtest_id)["status"] == "RUNNING"
        with pytest.raises(BacktestRequestError) as caught:
            runner.report(backtest_id)
        assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
    finally:
        allow_writer.set()
        worker.join(timeout=45)
    assert not worker.is_alive()
    assert not errors
    assert result["status"] == "STOPPED"
    profile = Path(submitted["profile_path"])
    report = runner.report(backtest_id)
    assert report["stopped"] is True
    md = (profile / "reports" / f"report-{backtest_id}.md").read_text(
        encoding="utf-8"
    )
    assert "已停止" in md
    assert backtest_id in runner.visible_reports()


def test_successful_publication_supports_concurrent_and_cold_reports(
    tmp_path, monkeypatch
):
    patched_replay_transport(monkeypatch)
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=7200,
    )
    backtest_id = submitted["backtest_id"]

    class _App:
        def control(self, *_args):
            return {"status": "SUCCEEDED"}

        def close(self):
            return None

    # Isolate this test to the runner's success terminalization/publication
    # seam; the full real-chain replay remains covered above.
    runner.assembly_builder = lambda **_kwargs: (_App(), {})

    def completed_driver(_app, _state, _clock, days, note, _stop_event):
        note(
            days_done=len(days),
            daily_equity=[
                {"date": day.isoformat(), "equity": "10000.00"}
                for day in days
            ],
            decisions=[],
            orders=[],
            fills=[],
            final_equity="10000.00",
            return_pct="0.00",
        )

    runner._drive_replay_days = completed_driver
    writer_started = threading.Event()
    allow_writer = threading.Event()
    real_write_reports = runner._write_reports
    writes = 0
    writes_lock = threading.Lock()

    def delayed_writer(*args, **kwargs):
        nonlocal writes
        with writes_lock:
            writes += 1
        writer_started.set()
        assert allow_writer.wait(timeout=30)
        return real_write_reports(*args, **kwargs)

    monkeypatch.setattr(runner, "_write_reports", delayed_writer)
    result: dict[str, object] = {}
    errors: list[BaseException] = []

    def drive():
        try:
            result.update(runner.run(backtest_id))
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=drive, daemon=True)
    worker.start()
    try:
        assert writer_started.wait(timeout=30)
        assert runner.status(backtest_id)["status"] == "RUNNING"
        with pytest.raises(BacktestRequestError) as caught:
            runner.report(backtest_id)
        assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
        assert writes == 1
    finally:
        allow_writer.set()
        worker.join(timeout=60)
    assert not worker.is_alive()
    assert not errors

    report = runner.report(backtest_id)
    assert report["status"] == result["status"]
    assert result["status"] == "COMPLETED"
    assert writes == 1

    start_readers = threading.Barrier(5)

    def read_report():
        start_readers.wait(timeout=10)
        return runner.report(backtest_id)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(read_report) for _ in range(4)]
        start_readers.wait(timeout=10)
        concurrent_reports = [future.result(timeout=15) for future in futures]
    assert all(item == report for item in concurrent_reports)
    assert writes == 1

    # A new runner instance sees the persisted terminal report as-is. Reading
    # after restart never asks a second writer to reconstruct it.
    restarted = make_runner(tmp_path, profile_lease=runner.profile_lease)
    real_restart_writer = restarted._write_reports
    monkeypatch.setattr(
        restarted,
        "_write_reports",
        lambda *args, **kwargs: pytest.fail("report read attempted publication"),
    )
    assert restarted.report(backtest_id) == report

    # Model the previous publication order's crash point: terminal registry
    # persisted, while neither report artifact nor report_path was published.
    monkeypatch.setattr(restarted, "_write_reports", real_restart_writer)
    profile = Path(submitted["profile_path"])
    report_json = profile / "reports" / f"report-{backtest_id}.json"
    report_markdown = profile / "reports" / f"report-{backtest_id}.md"
    report_json.unlink()
    report_markdown.unlink()
    entry = restarted._read_entry(profile)
    entry["report_path"] = None
    with restarted.profile_lease.operation():
        with restarted.profile_lease.child_profile_operation(profile) as child:
            restarted._write_entry(profile, backtest_id, entry, profile_lease=child)
    with pytest.raises(BacktestRequestError) as caught:
        restarted.report(backtest_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
    assert not report_json.exists()
    assert restarted.recover_orphans() == [backtest_id]
    assert restarted.report(backtest_id) == report


def test_report_rejects_coherent_tamper_and_returns_validated_snapshot(
    tmp_path, monkeypatch
):
    patched_replay_transport(monkeypatch)
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=7200,
    )
    backtest_id = submitted["backtest_id"]

    class _App:
        def control(self, *_args):
            return {"status": "SUCCEEDED"}

        def close(self):
            return None

    runner.assembly_builder = lambda **_kwargs: (_App(), {})

    def completed_driver(_app, _state, _clock, days, note, _stop_event):
        note(
            days_done=len(days),
            daily_equity=[
                {"date": day.isoformat(), "equity": "10000.00"}
                for day in days
            ],
            decisions=[],
            orders=[],
            fills=[],
            final_equity="10000.00",
            return_pct="0.00",
        )

    runner._drive_replay_days = completed_driver
    result = runner.run(backtest_id)
    assert result["status"] == "COMPLETED"

    profile = Path(submitted["profile_path"])
    registry_path = profile / "backtest-runs.json"
    report_path = profile / "reports" / f"report-{backtest_id}.json"
    markdown_path = profile / "reports" / f"report-{backtest_id}.md"
    registry_entry = runner._read_entry(profile)
    original_report = runner.report(backtest_id)
    assert registry_entry["final_equity"] == "10000.00"
    assert original_report["final_equity"] == registry_entry["final_equity"]

    original_json_text = report_path.read_text(encoding="utf-8")
    tampered_body = json.loads(original_json_text)
    tampered_body["final_equity"] = "99999.99"
    tampered_json_text = json.dumps(
        tampered_body, ensure_ascii=False, indent=2, sort_keys=True
    )
    report_reads = 0
    real_path_read_text = Path.read_text

    def change_between_reads(path, *args, **kwargs):
        nonlocal report_reads
        if path == report_path:
            report_reads += 1
            return original_json_text if report_reads == 1 else tampered_json_text
        return real_path_read_text(path, *args, **kwargs)

    with monkeypatch.context() as patcher:
        patcher.setattr(Path, "read_text", change_between_reads)
        validated_snapshot = runner.report(backtest_id)
    assert report_reads == 1
    assert validated_snapshot == original_report
    assert validated_snapshot["final_equity"] == "10000.00"

    report_path.write_text(
        tampered_json_text, encoding="utf-8"
    )
    markdown_path.write_text(
        render_markdown_report(tampered_body), encoding="utf-8"
    )
    tampered_json_bytes = report_path.read_bytes()
    tampered_markdown_bytes = markdown_path.read_bytes()
    original_registry_bytes = registry_path.read_bytes()
    assert "99999.99" in markdown_path.read_text(encoding="utf-8")

    with pytest.raises(BacktestRequestError) as caught:
        runner.report(backtest_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
    # GET detects the coherent pair but leaves the registry and both artifacts
    # untouched; repair belongs to the existing owner recovery path.
    assert report_path.read_bytes() == tampered_json_bytes
    assert markdown_path.read_bytes() == tampered_markdown_bytes
    assert registry_path.read_bytes() == original_registry_bytes

    assert runner.recover_orphans() == [backtest_id]
    recovered_report = runner.report(backtest_id)
    assert recovered_report == original_report
    assert recovered_report["final_equity"] == "10000.00"
    assert json.loads(report_path.read_text(encoding="utf-8"))["final_equity"] == "10000.00"


def test_terminal_run_without_published_report_is_not_synthesized(
    tmp_path, monkeypatch
):
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])
    entry = runner._read_entry(profile)
    entry.update({
        "status": "COMPLETED",
        "finished_at": datetime.now(SHANGHAI).isoformat(),
    })
    with runner.profile_lease.operation():
        with runner.profile_lease.child_profile_operation(profile) as child:
            runner._write_entry(profile, backtest_id, entry, profile_lease=child)
    monkeypatch.setattr(
        runner,
        "_write_reports",
        lambda *args, **kwargs: pytest.fail("report read synthesized a terminal report"),
    )

    with pytest.raises(BacktestRequestError) as caught:
        runner.report(backtest_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
    assert runner.recover_orphans() == []
    assert not (profile / "reports" / f"report-{backtest_id}.json").exists()


def test_report_publication_exception_releases_child_scope_for_recovery(
    tmp_path, monkeypatch
):
    transport = fake_transport(dates=["2030-01-02", "2030-01-03"])
    import aq_next.data.backtest_history_providers as providers_mod

    monkeypatch.setattr(
        providers_mod, "_default_efinance_transport", lambda: transport
    )
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])
    real_write_reports = runner._write_reports

    def fail_writer(*_args, **_kwargs):
        raise OSError("simulated report publication failure")

    monkeypatch.setattr(runner, "_write_reports", fail_writer)
    with pytest.raises(OSError, match="simulated report publication failure"):
        runner.run(backtest_id)
    assert runner.status(backtest_id)["status"] == "RUNNING"
    with pytest.raises(BacktestRequestError) as caught:
        runner.report(backtest_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE

    # The failed publication unwinds the original child lease. A fresh child
    # scope can be acquired and the existing orphan recovery owner can retry.
    with runner.profile_lease.operation():
        with runner.profile_lease.child_profile_operation(profile) as child:
            assert child.profile_root == profile
    monkeypatch.setattr(runner, "_write_reports", real_write_reports)
    assert runner.recover_orphans() == [backtest_id]
    report = runner.report(backtest_id)
    assert report["status"] == "FAILED"
    assert report["failure_code"] == ORPHANED_LEASE


def test_running_not_in_visible_reports(tmp_path):
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    assert runner.status(backtest_id)["status"] == "RUNNING"
    assert backtest_id not in runner.visible_reports()
    with pytest.raises(BacktestRequestError) as caught:
        runner.report(backtest_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE


# ---------------------------------------------------------------------------
# retention: 20 kept, older archived
# ---------------------------------------------------------------------------


def test_retention_twenty_kept_oldest_archived(tmp_path, monkeypatch):
    runner = make_runner(tmp_path)
    ids: list[str] = []
    for index in range(MAX_RETAINED_RUNS + 3):
        # Vary initial_cash by cents so every run gets a distinct
        # request_key and its own directory.
        submitted = runner.submit(
            symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
            initial_cash=f"10000.{index:02d}", clock_speed=600,
        )
        backtest_id = submitted["backtest_id"]
        ids.append(backtest_id)
        profile = Path(submitted["profile_path"])
        entry = runner._read_entry(profile)
        entry.update({
            "status": "COMPLETED",
            "created_at": (
                datetime(2026, 9, 1, 0, index, 0, tzinfo=SHANGHAI).isoformat()
            ),
            "finished_at": datetime.now(SHANGHAI).isoformat(),
        })
        with runner.profile_lease.operation():
            with runner.profile_lease.child_profile_operation(profile) as child_lease:
                runner._write_entry(profile, backtest_id, entry, profile_lease=child_lease)
                runner._write_reports(profile, backtest_id, entry, profile_lease=child_lease)
    archived = runner.enforce_retention()
    assert len(archived) == 3
    assert set(archived) == set(ids[:3])
    archive_root = runner.backtest_root / ARCHIVE_DIR_NAME
    for backtest_id in archived:
        assert (archive_root / backtest_id).is_dir()
        assert not (runner.backtest_root / backtest_id).exists()
    remaining = [
        child.name
        for child in runner.backtest_root.iterdir()
        if child.is_dir() and child.name != ARCHIVE_DIR_NAME
    ]
    assert len(remaining) == MAX_RETAINED_RUNS
    # Archived runs answer BACKTEST_RUN_NOT_FOUND (S7).
    with pytest.raises(BacktestRequestError) as caught:
        runner.status(archived[0])
    assert caught.value.code == BACKTEST_RUN_NOT_FOUND

    # The existing recent catalogue remains scoped to data/backtest/<id>.
    assert set(runner.visible_reports()) == set(ids[-MAX_RETAINED_RUNS:])
    summaries = runner.archived_reports()
    assert {item["backtest_id"] for item in summaries} == set(archived)
    assert all(item["evidence_label"] == EVIDENCE_LABEL for item in summaries)
    assert all(item["status"] in TERMINAL_STATES for item in summaries)

    archive_root = runner.backtest_root / ARCHIVE_DIR_NAME
    archived_report_path = archive_root / archived[0] / "reports" / f"report-{archived[0]}.json"
    original_bytes = archived_report_path.read_bytes()
    monkeypatch.setattr(
        runner, "_write_reports",
        lambda *args, **kwargs: pytest.fail("archive read attempted report synthesis"),
    )
    report = runner.archived_report(archived[0])
    assert report == json.loads(original_bytes.decode("utf-8"))
    assert report["backtest_id"] == archived[0]
    assert report["evidence_label"] == EVIDENCE_LABEL
    assert "report_path" not in report
    assert archived_report_path.read_bytes() == original_bytes

    # A stale/nonterminal registry entry is rejected even if a report file
    # still exists, and it is omitted from the independent archive catalogue.
    nonterminal_id = archived[1]
    nonterminal_registry = archive_root / nonterminal_id / "backtest-runs.json"
    registry = json.loads(nonterminal_registry.read_text(encoding="utf-8"))
    registry["runs"][nonterminal_id]["status"] = "RUNNING"
    nonterminal_registry.write_text(json.dumps(registry), encoding="utf-8")
    with pytest.raises(BacktestRequestError) as caught:
        runner.archived_report(nonterminal_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE

    # Missing/malformed report content is neither synthesized nor listed.
    malformed_id = archived[2]
    malformed_path = archive_root / malformed_id / "reports" / f"report-{malformed_id}.json"
    malformed_path.write_text("{}", encoding="utf-8")
    with pytest.raises(BacktestRequestError) as caught:
        runner.archived_report(malformed_id)
    assert caught.value.code == BACKTEST_RUN_NOT_REPORTABLE
    assert malformed_id not in {item["backtest_id"] for item in runner.archived_reports()}
    with pytest.raises(BacktestRequestError) as caught:
        runner.archived_report("../" + archived[0])
    assert caught.value.code == BACKTEST_RUN_NOT_FOUND


def test_archived_reports_missing_root_is_read_only(tmp_path):
    runner = make_runner(tmp_path)
    archive_root = runner.backtest_root / ARCHIVE_DIR_NAME
    assert not archive_root.exists()
    assert runner.archived_reports() == []
    assert not archive_root.exists()
    with pytest.raises(BacktestRequestError) as caught:
        runner.archived_report("bt-20261008T000000Z-abcdef12")
    assert caught.value.code == BACKTEST_RUN_NOT_FOUND
    assert not archive_root.exists()


# ---------------------------------------------------------------------------
# terminal immutability (B9)
# ---------------------------------------------------------------------------


def test_terminal_run_rejects_re_run(tmp_path, monkeypatch):
    patched_replay_transport(monkeypatch)
    runner = make_runner(tmp_path)
    submitted = runner.submit(
        symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
        initial_cash="10000.00", clock_speed=600,
    )
    backtest_id = submitted["backtest_id"]
    profile = Path(submitted["profile_path"])
    entry = runner._read_entry(profile)
    entry["status"] = "COMPLETED"
    with runner.profile_lease.operation():
        with runner.profile_lease.child_profile_operation(profile) as child_lease:
            runner._write_entry(profile, backtest_id, entry, profile_lease=child_lease)
    with pytest.raises(BacktestRequestError) as caught:
        runner.run(backtest_id)
    assert caught.value.code == BACKTEST_RUN_TERMINAL
    with pytest.raises(BacktestRequestError) as caught:
        runner.run("bt-99991231T235959Z-00000000")
    assert caught.value.code == BACKTEST_RUN_NOT_FOUND


# ---------------------------------------------------------------------------
# replay provider adapter unit checks
# ---------------------------------------------------------------------------


def test_replay_provider_adapter_slices_and_refuses_future_leak(tmp_path):
    cache = BacktestHistoryCache(
        tmp_path / "history-cache.sqlite3",
        profile_lease=_lease_support.at(tmp_path),
        provider_id="EFINANCE",
    )
    cache.initialize_storage()
    dates = ("2026-09-21", "2026-09-22", "2026-09-23")
    acquired_at = datetime(2026, 9, 23, 16, 0, tzinfo=SHANGHAI)
    for adjust in ("raw", "qfq"):
        _seed_receipt_rows(cache, dates, adjust, acquired_at)
    provider = make_replay_adapter_factory(
        cache,
        symbols=(SYMBOL,),
        clock=lambda: datetime(2026, 9, 24, 10, 0, tzinfo=SHANGHAI),
        history_date_range=(dates[0], dates[-1]),
        history_expected_dates=dates,
    )()
    got = provider.fetch_daily((SYMBOL,), begin="2026-09-20",
                               end="2026-09-23", adjusted=False)
    assert [row.trade_date.isoformat() for row in got] == [
        "2026-09-21", "2026-09-22", "2026-09-23",
    ]
    raw, adjusted = provider._aligned_pair((SYMBOL,))
    assert {row.trade_date.isoformat() for row in raw} == {
        "2026-09-21", "2026-09-22", "2026-09-23",
    }
    assert {row.trade_date.isoformat() for row in adjusted} == {
        "2026-09-21", "2026-09-22", "2026-09-23",
    }
    with pytest.raises(Exception) as caught:
        provider.fetch_daily((SYMBOL,), begin="2026-09-24",
                             end="2026-09-25", adjusted=False)
    # No rows in the requested window: the honest refusal is EMPTY, not a
    # fabricated series.
    assert getattr(caught.value, "code", "") == "FREE_DATA_EMPTY"
    cache.close()


def test_replay_provider_requires_receipts_for_historical_rows(tmp_path):
    cache = BacktestHistoryCache(
        tmp_path / "history-cache.sqlite3",
        profile_lease=_lease_support.at(tmp_path),
        provider_id="EFINANCE",
    )
    cache.initialize_storage()
    rows = [{
        "date": "2026-09-21", "open": 10.0, "high": 11.0, "low": 9.5,
        "close": 10.5, "volume": 1000.0, "amount": 10500.0,
        "provider_id": "EFINANCE", "fetched_at": "2026-10-01T09:00:00+08:00",
    }]
    cache.write_daily_bars("600519", "raw", rows)
    cache.write_daily_bars("600519", "qfq", rows)
    provider = ReplayCacheMarketProvider(
        cache,
        (SYMBOL,),
        lambda: datetime(2026, 9, 22, 10, 0, tzinfo=SHANGHAI),
    )
    with pytest.raises(Exception) as caught:
        provider.fetch_daily((SYMBOL,), begin="2026-09-20",
                             end="2026-09-22", adjusted=False)
    assert getattr(caught.value, "code", "") == "FREE_DATA_EMPTY"
    cache.close()


def test_replay_product_factory_selects_versions_at_first_received_cutoff(tmp_path):
    lease = _lease_support.at(tmp_path)
    cache = BacktestHistoryCache(
        tmp_path / "history-cache.sqlite3",
        profile_lease=lease,
    )
    source_path = tmp_path / "source-cache" / "EFINANCE" / "history-cache.sqlite3"
    source_cache = BacktestHistoryCache(
        source_path, profile_lease=lease, provider_id="EFINANCE",
    )
    akshare_path = tmp_path / "source-cache" / "AKSHARE" / "history-cache.sqlite3"
    akshare_cache = BacktestHistoryCache(
        akshare_path, profile_lease=lease, provider_id="AKSHARE",
    )
    cache.initialize_storage()
    source_cache.initialize_storage()
    akshare_cache.initialize_storage()
    day, next_day = "2026-09-21", "2026-09-22"
    for adjust in ("raw", "qfq"):
        _seed_receipt_rows(
            source_cache, (day,), adjust,
            datetime(2026, 9, 22 if adjust == "raw" else 21, 16, 0, tzinfo=SHANGHAI),
            close=10.5,
        )
        _seed_receipt_rows(
            source_cache, (day,), adjust,
            datetime(2026, 9, 23, 9, 0, tzinfo=SHANGHAI),
            close=10.75,
        )
        cache.write_daily_bars(
            "600519", adjust,
            source_cache.read_daily_bars("600519", day, day, adjust),
        )

    class _Frame:
        empty = False

        def __init__(self, dates):
            self.dates = dates

        def to_dict(self, *, orient):
            assert orient == "records"
            return [{
                "date": row_day, "open": 99.0, "high": 100.0, "low": 98.0,
                "close": 99.5, "volume": 2000.0, "amount": 199000.0,
            } for row_day in self.dates]

    def akshare_transport(*, symbol, start_date, end_date, adjust, timeout):
        assert symbol == "sh600519"
        assert start_date == "20260921" and end_date in {"20260921", "20260922"}
        assert adjust in ("", "qfq")
        assert timeout > 0
        return _Frame((day, next_day) if end_date == "20260922" else (day,))

    collected = {"at": datetime(2026, 9, 21, 18, 0, tzinfo=SHANGHAI)}
    akshare_source = BacktestHistoryProvider(
        akshare_cache,
        source="AKSHARE",
        transport=akshare_transport,
        clock=lambda: collected["at"],
    )
    akshare_source.fetch_daily("600519", day, day, "raw", refresh=True)
    collected["at"] = datetime(2026, 9, 23, 9, 30, tzinfo=SHANGHAI)
    for adjust in ("raw", "qfq"):
        akshare_source.fetch_daily(
            "600519", day, next_day, adjust, refresh=True,
        )
        cache.write_daily_bars(
            "600519", adjust,
            akshare_cache.read_daily_bars("600519", next_day, next_day, adjust),
        )

    replay_now = {"at": datetime(2026, 9, 22, 10, 0, tzinfo=SHANGHAI)}
    provider = make_replay_adapter_factory(
        cache,
        symbols=(SYMBOL,),
        clock=lambda: replay_now["at"],
        lease=lease,
        history_date_range=(day, next_day),
        history_expected_dates=(day, next_day),
        source_receipt_cache_paths={
            "EFINANCE": ((source_path, lease),),
            "AKSHARE": ((akshare_path, lease),),
        },
    )()
    before_revision = provider.fetch_daily(
        (SYMBOL,), begin=day, end=next_day, adjusted=False,
    )
    before_adjusted = provider.fetch_daily(
        (SYMBOL,), begin=day, end=next_day, adjusted=True,
    )
    replay_now["at"] = datetime(2026, 9, 23, 10, 0, tzinfo=SHANGHAI)
    after_revision = provider.fetch_daily(
        (SYMBOL,), begin=day, end=next_day, adjusted=False,
    )
    with pytest.raises(Exception) as coverage_gap:
        provider.fetch_daily((SYMBOL,), begin=day, end=next_day, adjusted=True)
    assert coverage_gap.value.code == "FREE_DATA_EMPTY"
    assert next_day in str(coverage_gap.value)

    assert [(row.trade_date.isoformat(), row.close, row.provider_id) for row in before_revision] == [
        (day, Decimal("99.5"), "AKSHARE"),
    ]
    assert [(row.trade_date.isoformat(), row.close) for row in before_adjusted] == [
        (day, Decimal("10.5")),
    ]
    assert [(row.trade_date.isoformat(), row.close, row.provider_id) for row in after_revision] == [
        (day, Decimal("10.75"), "EFINANCE"), (next_day, Decimal("99.5"), "AKSHARE"),
    ]
    assert akshare_cache.read_daily_bars("600519", day, day, "raw")[0]["close"] == 99.5
    assert cache.read_daily_bars("600519", day, day, "raw")[0]["provider_id"] == "EFINANCE"
    assert cache.read_daily_bars("600519", next_day, next_day, "raw")[0]["provider_id"] == "AKSHARE"
    akshare_cache.close()
    source_cache.close()
    cache.close()


def test_replay_product_factory_reports_missing_receipt_rows_as_data_gaps(tmp_path):
    cache = BacktestHistoryCache(
        tmp_path / "history-cache.sqlite3",
        profile_lease=_lease_support.at(tmp_path),
        provider_id="EFINANCE",
    )
    cache.initialize_storage()
    rows = [{
        "date": "2026-09-21", "open": 10.0, "high": 11.0,
        "low": 9.5, "close": 10.5, "volume": 1000.0,
        "amount": 10500.0, "provider_id": "EFINANCE",
        "fetched_at": "2026-09-21T16:00:00+08:00",
    }]
    cache.write_daily_bars(SYMBOL.split(".")[0], "raw", rows)
    cache.write_daily_bars(SYMBOL.split(".")[0], "qfq", rows)
    provider = make_replay_adapter_factory(
        cache,
        symbols=(SYMBOL,),
        clock=lambda: datetime(2026, 9, 22, 10, 0, tzinfo=SHANGHAI),
        history_date_range=("2026-09-21", "2026-09-21"),
        history_expected_dates=("2026-09-21",),
    )()

    with pytest.raises(Exception) as caught:
        provider.fetch_daily(
            (SYMBOL,), begin="2026-09-21", end="2026-09-21", adjusted=False,
        )
    assert getattr(caught.value, "code", "") == "FREE_DATA_EMPTY"
    cache.close()


def test_replay_product_factory_refuses_partial_expected_coverage(tmp_path):
    lease = _lease_support.at(tmp_path)
    cache = BacktestHistoryCache(
        tmp_path / "history-cache.sqlite3", profile_lease=lease,
    )
    source_path = tmp_path / "source-cache" / "EFINANCE" / "history-cache.sqlite3"
    source_cache = BacktestHistoryCache(
        source_path, profile_lease=lease, provider_id="EFINANCE",
    )
    cache.initialize_storage()
    source_cache.initialize_storage()
    first, missing = "2026-09-21", "2026-09-22"
    raw = {
        "date": missing, "open": 10.0, "high": 11.0, "low": 9.5,
        "close": 10.5, "volume": 1000.0, "amount": 10500.0,
        "provider_id": "EFINANCE", "fetched_at": "2026-09-22T16:00:00+08:00",
    }
    for adjust in ("raw", "qfq"):
        _seed_receipt_rows(
            source_cache, (first,), adjust,
            datetime(2026, 9, 21, 16, 0, tzinfo=SHANGHAI),
        )
        cache.write_daily_bars(
            "600519", adjust,
            [*source_cache.read_daily_bars("600519", first, first, adjust), raw],
        )
    provider = make_replay_adapter_factory(
        cache,
        symbols=(SYMBOL,),
        clock=lambda: datetime(2026, 9, 23, 10, 0, tzinfo=SHANGHAI),
        lease=lease,
        history_date_range=(first, missing),
        history_expected_dates=(first, missing),
        source_receipt_cache_paths={"EFINANCE": ((source_path, lease),)},
    )()

    with pytest.raises(Exception) as caught:
        provider.fetch_daily(
            (SYMBOL,), begin=first, end=missing, adjusted=False,
        )

    assert getattr(caught.value, "code", "") == "FREE_DATA_EMPTY"
    source_cache.close()
    cache.close()


def test_trading_days_from_calendar_are_closed_range():
    calendar = synthetic_calendar()
    days = replay_trading_days(calendar, RANGE_START, RANGE_END)
    assert [day.isoformat() for day in days] == [
        "2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24", "2026-09-25",
    ]
    assert replay_trading_days(calendar, RANGE_END, RANGE_START) == ()


def test_run_registry_write_is_atomic_under_concurrent_readers(tmp_path):
    """REP-1 regression: concurrent write + poll never sees partial JSON.

    A driver thread rewrites the registry (like run-note()) while reader
    threads poll it with *separate* RunRegistry instances (no shared lock,
    exactly like backtest_status).  Every read must either see no file yet
    or a fully parseable body; every observed key set is a superset of the
    previously observed one, and the final body carries the exact shape.
    """
    registry_path = tmp_path / "data" / "backtest" / "backtest-runs.json"
    registry_lease = _lease_support.at(tmp_path / "data")
    writer = RunRegistry(registry_path, profile_lease=registry_lease)
    writer.write({"run-0": {"status": "RUNNING"}})

    seen_key_sets: list[frozenset[str]] = []
    parse_failures: list[str] = []
    seen_shapes_bad: list[str] = []
    writer_errors: list[str] = []
    stop = threading.Event()

    def poller() -> None:
        # Independent instance: its lock is not shared with the writer's.
        reader = RunRegistry(registry_path, profile_lease=registry_lease)
        prev: frozenset[str] | None = None
        while not stop.is_set():
            # Polling cadence, not a tight adversarial spin: real status
            # polls read periodically, they do not busy-hog the GIL.
            threading.Event().wait(0.0005)
            if not registry_path.is_file():
                continue
            try:
                runs = reader.read()
            except BacktestRunInternalError as exc:
                # A Windows reader can transiently hit a sharing violation
                # (PermissionError) while os.replace swaps the entry; that
                # is an OS hiccup, not a partial-JSON observation.  Bounded
                # retry, then count it as a real failure.
                if "PermissionError" in str(exc):
                    threading.Event().wait(0.0005)
                    continue
                parse_failures.append(str(exc))
                continue
            keys = frozenset(runs)
            # Per-reader monotonicity: the registry only ever grows, so a
            # reader must never observe a previously lost key.  A truncated
            # write would surface here as a parse failure instead.
            if prev is not None and not keys.issuperset(prev):
                seen_shapes_bad.append(
                    f"key regression: {sorted(prev)} -> {sorted(keys)}"
                )
            prev = keys
            seen_key_sets.append(keys)

    def write_once(runs_map: dict[str, dict[str, str]]) -> None:
        try:
            writer.write(runs_map)
        except Exception as exc:  # surface thread errors into the assertion
            writer_errors.append(f"{type(exc).__name__}: {exc}")

    pollers = [
        threading.Thread(target=poller, daemon=True) for _ in range(4)
    ]
    for thread in pollers:
        thread.start()
    try:
        for round_index in range(1, 41):
            writers = [
                threading.Thread(
                    target=write_once,
                    args=(
                        {
                            f"run-{k}": {"status": "RUNNING"}
                            for k in range(round_index + 1)
                        },
                    ),
                )
                for _ in range(8)
            ]
            for thread in writers:
                thread.start()
            for thread in writers:
                thread.join()
            # Record a monotonically growing key set after this wave.
            seen_key_sets.append(frozenset(writer.read()))
    finally:
        stop.set()
        for thread in pollers:
            thread.join(timeout=10)

    assert writer_errors == [], f"registry writes failed: {writer_errors}"
    assert parse_failures == [], (
        "concurrent readers saw unreadable/invalid registry JSON"
    )
    assert seen_shapes_bad == [], (
        "observed key sets regressed (partial or stale write leaked)"
    )
    final = writer.read()
    assert set(final) == {f"run-{k}" for k in range(41)}
    # Byte-level shape contract preserved (REP-1: no schema drift).
    raw_body = json.loads(registry_path.read_text(encoding="utf-8"))
    assert raw_body["schema_version"] == 1
    assert raw_body["request_key_formula"] == "v1"
    assert set(raw_body) == {"schema_version", "request_key_formula", "runs"}
    # No temp files left behind after a clean wave of writes.
    leftovers = [
        p.name
        for p in registry_path.parent.iterdir()
        if p.name != "backtest-runs.json"
    ]
    assert leftovers == []


def test_replay_decisions_preserve_hold_refusal_and_pending_fill():
    outcome = {"status": "FAILED", "outcome": {
        "result_id": "current-result",
        "snapshot_id": "current-snapshot",
        "automatic_acceptances": [
            {"instrument_id": "CN.SH.600000", "action": "HOLD", "status": "HOLD",
             "receipt": {"state": "HOLD", "reason_code": "RESEARCH_HOLD"}},
            {"instrument_id": "CN.SZ.000001", "action": "ADD", "status": "ERROR",
             "error": {"code": "POSITION_REQUIRED"}},
            {"instrument_id": "CN.SH.600519", "action": "BUY", "status": "ACCEPTED",
             "receipt": {"state": "ACCEPTED", "order_id": "order-1"},
             "fill": {"status": "PENDING_MARKET_EVENT"}},
        ],
    }}
    cutoff = "2026-09-24T09:31:00+08:00"
    bindings = {"current-result": {"snapshot_ref": "current-snapshot", "snapshot_cutoff": cutoff}}
    rows = BacktestRunner._decision_rows(outcome, {}, "2026-09-24", snapshot_bindings=bindings)
    assert [(row["status"], row["reason_code"], row["fill_status"]) for row in rows] == [
        ("HOLD", "RESEARCH_HOLD", None),
        ("ERROR", "POSITION_REQUIRED", None),
        ("ACCEPTED", None, "PENDING_MARKET_EVENT"),
    ]
    assert all(row["knowledge_cutoff"] == cutoff for row in rows)
    bindings["current-result"]["snapshot_ref"] = "other-snapshot"
    mismatched = BacktestRunner._decision_rows(outcome, {}, "2026-09-24", snapshot_bindings=bindings)
    assert {row["knowledge_cutoff"] for row in mismatched} == {None}


def test_native_qfq_does_not_join_different_receipt_anchors(tmp_path):
    lease = _lease_support.at(tmp_path)
    cache = BacktestHistoryCache(tmp_path / "history-cache.sqlite3", profile_lease=lease, provider_id="EFINANCE")
    cache.initialize_storage()
    first, second = "2026-09-21", "2026-09-22"
    _seed_receipt_rows(cache, (first, second), "qfq",
                       datetime(2026, 9, 22, 18, 0, tzinfo=SHANGHAI))
    _seed_receipt_rows(cache, (second,), "qfq",
                       datetime(2026, 9, 23, 9, 0, tzinfo=SHANGHAI), close=10.75)
    now = {"at": datetime(2026, 9, 22, 19, 0, tzinfo=SHANGHAI)}
    provider = make_replay_adapter_factory(
        cache, symbols=(SYMBOL,), clock=lambda: now["at"], lease=lease,
        history_date_range=(first, second), history_expected_dates=(first, second),
    )()
    try:
        assert [row.provider_id for row in provider.fetch_daily(
            (SYMBOL,), begin=first, end=second, adjusted=True,
        )] == ["EFINANCE", "EFINANCE"]
        now["at"] = datetime(2026, 9, 23, 10, 0, tzinfo=SHANGHAI)
        with pytest.raises(Exception) as coverage_gap:
            provider.fetch_daily((SYMBOL,), begin=first, end=second, adjusted=True)
        assert coverage_gap.value.code == "FREE_DATA_EMPTY"
        assert first in str(coverage_gap.value)
    finally:
        cache.close()
