from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading

import pytest

from aq_next.core import Charge, FeeLine, FeeProfile, FeeScope, FeeUniverse, Fixed, Rounding
from aq_next.data.snapshots import SCHEMA_VERSION, SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.finite_policy import SimulationRule
from aq_next.execution.intraday_policy import SyntheticIntradayPolicy
from aq_next.paper_application import (
    PaperApplicationError,
    PaperApplicationSpec,
    _acceptance_error,
    _ScheduledResearchRunner,
    create_paper_application,
    recover_paper_application,
)
from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
from aq_next.paper_scheduler import BoundedClock, PaperScheduler, ScheduleManifest, ScheduledPaperResearch
from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore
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
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError


CALENDAR = ("2026-09-15", "2026-09-16")


class _Clock:
    value = "2026-09-15T10:01:00+08:00"

    def __call__(self) -> ClockReading:
        instant = datetime.fromisoformat(self.value)
        return ClockReading(instant, instant, "CONTROLLED_TEST_CLOCK")


class _ModelHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args) -> None:
        pass

    def do_POST(self) -> None:
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
        self.server.requests.append(payload)
        if binding["task_id"] in self.server.blocked_tasks:
            self.server.started.set()
            self.server.release.wait(timeout=3)
        content = {
            "task_id": binding["task_id"],
            "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [
                {
                    "instrument_id": instrument_id,
                    "action": self.server.actions[instrument_id],
                    "rationale": "controlled fixed mechanism output; not a market or model claim",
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


@pytest.fixture
def model_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _ModelHandler)
    server.requests = []
    server.actions = {
        "CN.SH.600519": "BUY",
        "CN.SZ.000001": "BUY",
    }
    server.blocked_tasks = set()
    server.started = threading.Event()
    server.release = threading.Event()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server, f"http://127.0.0.1:{server.server_port}/v1"
    finally:
        server.release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _fee(side: str) -> FeeProfile:
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), side, "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-14", "2026-09-21", ("TOTAL",), ("total",))
    return FeeProfile(
        f"automatic-runner-{side}@1",
        scope,
        "2026-09-14",
        "2026-09-21",
        "2026-09-14T17:00:00+08:00",
        ("TOTAL",),
        universe,
        (FeeLine("total", "TOTAL", Charge(("TOTAL",), Fixed("0.00"), Rounding("0.01", "EXACT"))),),
        (),
        Rounding("0.01", "EXACT"),
    )


def _policy() -> SyntheticIntradayPolicy:
    return SyntheticIntradayPolicy(
        "automatic-policy@1",
        _fee("BUY"),
        _fee("SELL"),
        (
            SimulationRule("CN.SH.600519", "10.00", "10.20", 100, 100, 200),
            SimulationRule("CN.SZ.000001", "11.00", "11.20", 100, 100, 200),
        ),
        "2026-09-14T17:00:00+08:00",
        "1.00",
        100000,
        (("09:30:00", "11:30:00"), ("13:00:00", "15:00:00")),
    )


def _snapshot_bytes() -> bytes:
    instruments = [
        {"instrument_id": "CN.SH.600519", "symbol": "600519.SH", "name": "synthetic-a", "exchange": "SSE"},
        {"instrument_id": "CN.SZ.000001", "symbol": "000001.SZ", "name": "synthetic-b", "exchange": "SZSE"},
    ]
    prices = []
    adjusted = []
    for item, price in zip(instruments, ("10.00", "11.00"), strict=True):
        row = {
            "instrument_id": item["instrument_id"],
            "trade_date": "2026-09-14",
            "available_at": "2026-09-14T17:00:00+08:00",
            "open": price,
            "high": price,
            "low": price,
            "close": price,
            "volume": 10000,
        }
        prices.append(row)
        adjusted.append({**row, "adjustment_version": "CONTROLLED-QFQ@1"})
    payload = {
        "schema": SCHEMA_VERSION,
        "snapshot_id": "automatic-runner-snapshot",
        "revision_id": "controlled-r1",
        "supersedes": None,
        "snapshot_at": "2026-09-14T18:00:00+08:00",
        "timezone": "Asia/Shanghai",
        "source": {
            "provider_id": "CONTROLLED_TEST_SOURCE",
            "origin": "OBSERVED",
            "locator": "do-not-open://controlled-fixture",
        },
        "instruments": instruments,
        "calendar": [
            {
                "exchange": exchange,
                "trade_date": "2026-09-14",
                "is_trading_day": True,
                "available_at": "2026-09-13T18:00:00+08:00",
            }
            for exchange in ("SSE", "SZSE")
        ],
        "prices": {"raw": prices, "research_adjusted": adjusted},
        "financials": [
            {
                "instrument_id": item["instrument_id"],
                "period_end": "2026-06-30",
                "published_at": "2026-08-30T18:00:00+08:00",
                "available_at": "2026-08-30T18:01:00+08:00",
                "fields": {"revenue": "100.00", "net_profit": "10.00"},
            }
            for item in instruments
        ],
        "event_responses": [
            {
                "instrument_id": item["instrument_id"],
                "status": "NO_EVENT",
                "available_at": "2026-09-14T18:00:00+08:00",
                "coverage_start": "2026-09-14",
                "coverage_end": "2026-09-14",
                "events": [],
            }
            for item in instruments
        ],
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _model_client(budget_store, server_url):
    return BudgetedModelClient(
        store=budget_store,
        grant_id="automatic-model@1",
        provider_config=LLMProviderConfig(
            "openai-compatible", server_url, "controlled-model", "controlled-model", 30, 2,
        ),
        api_key="controlled-test-secret",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "CONTROLLED_TEST_SERVER"
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
    )


def _runner_spec(policy, symbols):
    schedule = ScheduleManifest(
        "automatic-schedule@1",
        1,
        "automatic-calendar@1",
        CALENDAR,
        ("10:00:00",),
        "09:30:00",
        "11:30:00",
        "11:30:00",
        max_lateness_seconds=120,
    )
    return PaperApplicationSpec(
        mode="PAPER",
        account_id="automatic-paper",
        initial_cash="10000.00",
        strategy_version="AUTOMATIC-STRATEGY@1",
        policy=policy,
        calendar_id="automatic-calendar@1",
        calendar_days=CALENDAR,
        schedule=schedule,
        symbols=symbols,
        model_grant_id="automatic-model@1",
        model_grant_version=1,
        model_account_id="automatic-model-account",
        model_name="controlled-model",
        model_provider_id="CONTROLLED_TEST_SERVER",
        data_binding_id="controlled-data@1",
        clock_binding_id="controlled-clock@1",
        real_data_ready=True,
        trusted_clock_ready=True,
    )


def _build_runner(profile, server_url, *, profile_lease, symbols=("600519.SH", "000001.SZ")):
    clock = _Clock()
    budget_store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
    budget_store.register_grant(BudgetGrant(
        "automatic-model@1", 1, "automatic-model-account", BudgetKind.MODEL, "USD",
        Decimal("5"), Decimal("1"), 5, 128,
    ))
    client = _model_client(budget_store, server_url)
    snapshots = SnapshotStore(profile / "imports", profile_lease=profile_lease)
    policy = _policy()
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"automatic-calendar@1": CALENDAR},
        clock=clock,
        profile_lease=profile_lease,
    )
    ledger.initialize("automatic-paper", "10000.00", origin="SYNTHETIC")
    ledger.control("controlled-start", 0, "resume")
    runtime = ApplicationRuntime(
        profile_dir=profile,
        snapshot_store=snapshots,
        budget_client=client,
        ledger=ledger,
        coordinator=PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=profile_lease),
        strategy_version="AUTOMATIC-STRATEGY@1",
        research_clock=lambda: datetime.fromisoformat(clock.value),
    )
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    spec = _runner_spec(policy, symbols)
    schedule = spec.schedule
    task = ScheduledPaperResearch(
        task_key="automatic-task@2026-09-15T10:00:00+08:00",
        schedule_id=schedule.schedule_id,
        manifest_version=schedule.version,
        manifest_digest="controlled-manifest-digest",
        calendar_id=spec.calendar_id,
        scheduled_for="2026-09-15T10:00:00+08:00",
        clock_lower=clock.value,
        clock_upper=clock.value,
        clock_origin="CONTROLLED_TEST_CLOCK",
    )
    runner = _ScheduledResearchRunner(
        runtime,
        spec,
        lambda: datetime.fromisoformat(clock.value),
        lambda _task: snapshot,
    )
    return runner, task, runtime, ledger


@pytest.mark.parametrize("fill_confirmation_error", [False, True], ids=["normal", "fill-error"])
def test_runner_automatically_accepts_every_issued_intent_with_bound_inputs(
    model_server, tmp_path, monkeypatch, fill_confirmation_error,
):
    from test_paper_application import _write_profile_manifest

    server, url = model_server
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)

    clock = _Clock()
    symbols = ("600519.SH",) if fill_confirmation_error else ("600519.SH", "000001.SZ")
    spec = replace(
        _runner_spec(_policy(), symbols),
        model_ready=True,
        paper_fill_ready=True,
    )
    capability = PaperRuntimeReadinessCapability(
        model_ready=True,
        data_ready=True,
        trusted_clock_ready=True,
        model_evidence="CONTROLLED_TEST_SERVER",
        data_evidence="CONTROLLED_TEST_SNAPSHOT",
        clock_evidence="CONTROLLED_TEST_CLOCK",
        paper_fill_ready=True,
        fill_evidence="CONTROLLED_TEST_INTRADAY_EVENTS",
    )
    _write_profile_manifest(profile, spec)
    budget_path = profile / "model-budget.sqlite3"
    budget = BudgetStore(budget_path, profile_lease=lease)
    budget.register_grant(BudgetGrant(
        spec.model_grant_id, 1, spec.model_account_id, BudgetKind.MODEL, "USD",
        Decimal("5"), Decimal("1"), 5, 128,
    ))

    class EventResolver:
        def resolve_order(self, order):
            available_at = "2026-09-15T10:02:15+08:00"
            if fill_confirmation_error and clock.value == "2026-09-15T10:01:00+08:00":
                clock.value = "2026-09-15T10:03:00+08:00"
            if clock().lower < datetime.fromisoformat(available_at):
                return None
            terms = order["terms"]
            instrument = terms["instrument_id"]
            return {
                "origin": "SYNTHETIC",
                "instrument_id": instrument,
                "target_date": terms["target_date"],
                "price_basis": "RAW",
                "policy_id": terms["policy_id"],
                "available_at": available_at,
                "occurred_at": "2026-09-15T10:02:10+08:00",
                "kind": "EVENT",
                "price": {"CN.SH.600519": "10.00", "CN.SZ.000001": "11.00"}[instrument],
                "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
                "fee_resolution": "DETERMINED",
                "event_reference": f"controlled-event-{instrument}",
                "executable_quantity": 100,
                "liquidity_basis": "TRADE",
                "timing_policy_id": terms["timing_policy_id"],
                "execution_policy_digest": order["execution_policy_digest"],
            }

    resolver = EventResolver()
    snapshot = None

    def open_host(factory, current_lease):
        return factory(
            profile_dir=profile,
            profile_lease=current_lease,
            spec=spec,
            snapshot_store=SnapshotStore(profile / "imports", profile_lease=current_lease),
            budget_client=_model_client(BudgetStore(budget_path, profile_lease=current_lease), url),
            ledger_clock=clock,
            research_clock=lambda: clock().upper,
            snapshot_resolver=lambda _task: snapshot,
            event_resolver=resolver,
            readiness_capability=capability,
        )

    app = open_host(create_paper_application, lease)
    try:
        snapshot = app._runtime.import_snapshot(
            _snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        clock.value = "2026-09-15T09:59:00+08:00"
        app.control("controlled-start", "RESUME")
        clock.value = "2026-09-15T10:01:00+08:00"
        reading = clock()
        original_confirm = app._runtime.confirm
        confirmations = []

        def fail_first_confirmation(*args, **kwargs):
            confirmations.append(args[1])
            if len(confirmations) == 1:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "controlled settlement interruption")
            return original_confirm(*args, **kwargs)

        if fill_confirmation_error:
            monkeypatch.setattr(app._runtime, "confirm", fail_first_confirmation)
        tick = app.tick(BoundedClock(reading.lower, reading.upper, reading.origin))
        assert tick["status"] == "SUCCEEDED", dict(tick)
        outcome = tick["outcome"]
        assert outcome["automatic_acceptance"] == "COMPLETED"
        assert outcome["acceptance_binding"] == {
            "task_key": tick["task_key"],
            "schedule_id": spec.schedule.schedule_id,
            "manifest_version": spec.schedule.version,
            "target_date": "2026-09-15",
            "policy_id": spec.policy.policy_id,
            "calendar_id": spec.calendar_id,
        }
        acceptances = outcome["automatic_acceptances"]
        expected_instruments = ["CN.SH.600519"] if fill_confirmation_error else ["CN.SH.600519", "CN.SZ.000001"]
        assert [item["instrument_id"] for item in acceptances] == expected_instruments
        assert all(item["receipt"]["state"] == "ACCEPTED" for item in acceptances)
        if fill_confirmation_error:
            accepted, = acceptances
            assert accepted["status"] == "ACCEPTED"
            assert accepted["receipt"]["order_id"] == confirmations[0]
            assert accepted["fill"]["status"] == "ERROR"
            assert accepted["fill"]["error"]["code"] == "CONFIRM_RESULT_UNKNOWN"
        assert len(server.requests) == 1

        orders = app._runtime.read_ledger()["orders"]
        assert len(orders) == len(expected_instruments)
        assert all(order["risk_admission"]["round_key"] == tick["task_key"] for order in orders.values())
        clock.value = "2026-09-15T10:03:00+08:00"
        app._process_pending_fills()
        settled = app._runtime.read_ledger()
        assert len(settled["orders"]) == len(expected_instruments)
        assert all(order["state"] == "FILLED" for order in settled["orders"].values()), app._fill_errors
        assert settled["cash"] == ("9000.00" if fill_confirmation_error else "7900.00")
        assert sum(lot["quantity"] for lot in settled["lots"]) == 100 * len(expected_instruments)
        assert app._scheduler.status()["last_task"]["outcome"] == outcome
    finally:
        app.close()
        lease.close()

    with ProfileLease.acquire(profile) as reopened_lease:
        reopened = open_host(recover_paper_application, reopened_lease)
        try:
            reopened._process_pending_fills()
            persisted = reopened._runtime.read_ledger()
            for field in ("cash", "lots", "orders"):
                assert persisted[field] == settled[field]
            assert reopened._scheduler.status()["last_task"]["outcome"] == outcome
            assert len(server.requests) == 1
        finally:
            reopened.close()


def test_empty_all_market_scope_skips_before_snapshot_model_and_ledger_acceptance(
    model_server, tmp_path, isolated_profile_lease_factory,
):
    server, url = model_server
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    runner, _task, runtime, ledger = _build_runner(
        profile, url, profile_lease=lease, symbols=("600519.SH",)
    )
    calls = []

    def empty_scope(task, ledger_snapshot):
        calls.append((task.task_key, ledger_snapshot["version"]))
        return (), {"reason_code": "WAITING_MARKET_DATA", "selected_symbols": [],
                    "candidate_count": 0, "scope_status": "WAITING"}

    scoped_runner = _ScheduledResearchRunner(
        runtime,
        runner._spec,
        lambda: datetime.fromisoformat("2026-09-15T10:01:00+08:00"),
        lambda *_args, **_kwargs: pytest.fail("empty scope must not fetch a snapshot"),
        research_scope_resolver=empty_scope,
    )
    scheduler = PaperScheduler.create(
        ledger.path.parent, profile_lease=lease, manifest=runner._spec.schedule,
        command_key="create-empty-scope-schedule", runner=scoped_runner,
    )
    try:
        result = scheduler.tick(BoundedClock(
            datetime.fromisoformat("2026-09-15T10:01:00+08:00"),
            datetime.fromisoformat("2026-09-15T10:01:00+08:00"),
            "CONTROLLED_TEST_CLOCK",
        ))
        assert result["status"] == "SKIPPED"
        assert result["outcome"]["skip_reason"] == "WAITING_MARKET_DATA"
        assert calls == [(result["task_key"], ledger.snapshot()["version"])]
        assert server.requests == []
        assert ledger.snapshot()["orders"] == {}
    finally:
        scheduler.close()


def test_runner_preserves_a_real_hold_receipt_without_creating_an_order(model_server, tmp_path, isolated_profile_lease_factory):
    server, url = model_server
    server.actions["CN.SH.600519"] = "HOLD"
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    runner, task, _runtime, ledger = _build_runner(profile, url, profile_lease=lease, symbols=("600519.SH",))

    outcome = runner(task)

    assert outcome["actions"] == ["HOLD"]
    assert outcome["automatic_acceptances"] == [{
        "instrument_id": "CN.SH.600519",
        "action": "HOLD",
        "status": "HOLD",
        "receipt": {
            "state": "HOLD",
            "reason_code": "RESEARCH_HOLD",
        },
    }]
    assert ledger.snapshot()["orders"] == {}


def test_partial_failure_is_explicit_and_preserves_prior_acceptance(model_server, tmp_path, isolated_profile_lease_factory):
    server, url = model_server
    server.actions["CN.SZ.000001"] = "ADD"
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    runner, task, _runtime, ledger = _build_runner(profile, url, profile_lease=lease)

    outcome = runner(task)

    assert outcome["automatic_acceptance"] == "PARTIAL"
    assert outcome["automatic_acceptances"][0]["status"] == "ACCEPTED"
    assert outcome["automatic_acceptances"][1] == {
        "instrument_id": "CN.SZ.000001",
        "action": "ADD",
        "status": "ERROR",
        "error": {
            "code": "POSITION_REQUIRED",
            "type": "LedgerError",
        },
    }
    assert len(ledger.snapshot()["orders"]) == 1


def test_pause_during_research_is_rechecked_before_every_automatic_acceptance(
    model_server, tmp_path, isolated_profile_lease_factory,
):
    server, url = model_server
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    runner, task, runtime, ledger = _build_runner(profile, url, profile_lease=lease)
    server.blocked_tasks.add(task.task_key)

    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(runner, task)
        assert server.started.wait(timeout=2)
        runtime.pause("pause-during-automatic-research")
        server.release.set()
        outcome = pending.result(timeout=3)

    assert outcome["automatic_acceptance"] == "FAILED"
    assert outcome["automatic_acceptances"] == [
        {
            "instrument_id": instrument_id,
            "action": "BUY",
            "status": "ERROR",
            "error": {
                "code": "LEDGER_CHANGED_DURING_RESEARCH",
                "type": "ApplicationRuntimeError",
            },
        }
        for instrument_id in ("CN.SH.600519", "CN.SZ.000001")
    ]
    assert ledger.snapshot()["orders"] == {}


def test_acceptance_error_preserves_the_specific_code_of_a_codeless_ledger_fault():
    """The recorded reason must survive for every failed automatic action.

    ``ApplicationRuntimeError`` and ``LedgerError`` both expose a stable
    ``.code``.  ``LedgerError`` used to carry only a message, so this receipt
    collapsed every ledger fault to ``code="LedgerError"`` and the real reason
    (for example ``RESEARCH_CAUSALITY_INVALID``) became unrecoverable after the
    run.  ``LedgerError`` now always sets ``.code`` (default ``LEDGER_ERROR``),
    so the receipt keeps the specific reason; the message fallback below still
    covers any future exception type that carries no code at all.
    """
    assert _acceptance_error(
        ApplicationRuntimeError("ACCEPTANCE_NOT_COMMITTED", "no durable receipt exists")
    ) == {"code": "ACCEPTANCE_NOT_COMMITTED", "type": "ApplicationRuntimeError"}
    assert _acceptance_error(LedgerError("RESEARCH_CAUSALITY_INVALID")) == {
        "code": "RESEARCH_CAUSALITY_INVALID",
        "type": "LedgerError",
    }
    # A message-less ledger fault still yields a non-empty, stable code rather
    # than the bare class name.
    assert _acceptance_error(LedgerError()) == {"code": "LEDGER_ERROR", "type": "LedgerError"}
    # Detail embedded in the first argument keeps the bare code while the
    # human-readable text stays in the message.
    embedded = LedgerError("CLOCK_UNTRUSTED: install a bounded trusted runtime clock")
    assert embedded.code == "CLOCK_UNTRUSTED"
    assert str(embedded) == "CLOCK_UNTRUSTED: install a bounded trusted runtime clock"
    assert _acceptance_error(embedded) == {"code": "CLOCK_UNTRUSTED", "type": "LedgerError"}
    # An exception type with no code at all still falls back to its message.
    assert _acceptance_error(ValueError("SOME_LOWER_LEVEL_REASON")) == {
        "code": "SOME_LOWER_LEVEL_REASON",
        "type": "ValueError",
    }


# --- the research budget layer reaches the real call ------------------------
#
# ``_research_scope`` decides which instruments a cycle may review.  A unit test
# of that function is not evidence that the product uses its answer, so these
# two go through the real runner: one watches the symbols that actually reach
# ``research_snapshot``, the other takes the rotation cursor off the task the
# durable scheduler claimed.

def test_the_runner_researches_exactly_the_bounded_universe_it_reports(
    model_server, tmp_path, isolated_profile_lease_factory,
):
    from aq_next.execution.paper_default_policy import instrument_key
    from aq_next.paper_application import _RESEARCH_UNIVERSE_MAX

    server, url = model_server
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    runner, task, runtime, _ledger = _build_runner(profile, url, profile_lease=lease)
    sent: dict = {}
    original = runtime.research_snapshot

    def recording(*args, **kwargs):
        sent["symbols"] = tuple(kwargs.get("symbols") or ())
        return original(*args, **kwargs)

    runtime.research_snapshot = recording
    outcome = runner(task)

    scope = outcome["research_scope"]
    assert sent["symbols"], "the runner must call the runtime"
    assert [instrument_key(value) for value in sent["symbols"]] == scope["requested"], (
        "the report has to describe the request that was actually made"
    )
    assert scope["universe_max"] == _RESEARCH_UNIVERSE_MAX
    assert scope["cycle_index"] == 0, "this is the first slot of the schedule"
    assert scope["deferred"] == {}
    assert len(sent["symbols"]) <= _RESEARCH_UNIVERSE_MAX


def test_the_rotation_cursor_is_taken_from_the_claimed_task(model_server, tmp_path, isolated_profile_lease_factory):
    """The cursor is the scheduler's slot, so it needs no counter of its own."""
    from aq_next.paper_scheduler import PaperScheduler

    server, url = model_server
    profile = tmp_path / "controlled-automatic-runner"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    runner, task, runtime, _ledger = _build_runner(profile, url, profile_lease=lease)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    slots = PaperScheduler._all_slots(runner._spec.schedule)
    assert len(slots) == len(CALENDAR), "one run time per trading day"

    for index, slot in enumerate(slots):
        claimed = replace(task, scheduled_for=slot.isoformat())
        _symbols, report = runner._research_scope(snapshot, runner._spec, claimed)
        assert report["cycle_index"] == index

    # A task whose slot is not in the manifest still researches; the cursor
    # falls back instead of costing the cycle its holdings review.
    _symbols, report = runner._research_scope(
        snapshot, runner._spec, replace(task, scheduled_for="2027-01-04T10:00:00+08:00")
    )
    assert report["cycle_index"] == 0
