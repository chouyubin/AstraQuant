from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from aq_next.core import Charge, FeeLine, FeeProfile, FeeScope, FeeUniverse, Fixed, Rounding
from aq_next.data.snapshots import SCHEMA_VERSION, SnapshotStore, SourceOrigin
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.finite_policy import SimulationRule, SyntheticFinitePolicy
from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    ConsumptionPolicy,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError, ShadowResearchRuntime

import os
from aq_next.persistence.profile_lease import (
    ProfileLease, ProfileLeaseError, LOCK_FILE_NAME,
    CHILD_FAMILY_FILE_NAME, PROFILE_RETIREMENT_FILE_NAME,
)


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


_SCHEDULERS: list = []
_BOUND_SCHEDULERS: dict = {}
_SCHEDULERS_BY_PROFILE: dict = {}


def _profile_key(profile) -> str:
    return os.path.normcase(os.path.normpath(os.path.abspath(str(profile))))


def _close_schedulers():
    while _SCHEDULERS:
        scheduler = _SCHEDULERS.pop()
        try:
            scheduler.close()
        except Exception:  # a closed scheduler must never mask the test result
            pass
    _BOUND_SCHEDULERS.clear()
    _SCHEDULERS_BY_PROFILE.clear()


def bound_scheduler(runtime):
    """The scheduler ``_build_paper`` created for, and bound to, ``runtime``.

    A profile can own exactly one scheduler file, so a test that needs a
    different ``ScheduleManifest`` has to hand it to ``_build_paper`` up front
    (``schedule_manifest=``) instead of creating a second scheduler beside it:
    a second ``PaperScheduler.create`` on the same profile raises
    ``SCHEDULER_ALREADY_EXISTS``, and binding a second instance would raise
    ``PAPER_EMERGENCY_STOP_OWNER_CONFLICT``.  Fetch the one already bound here.
    """
    scheduler = _BOUND_SCHEDULERS.get(id(runtime))
    if scheduler is None:
        raise AssertionError(
            "this runtime was not built by _build_paper, so it has no bound scheduler"
        )
    return scheduler


def scheduler_for(profile, *, required=True):
    """The scheduler that already owns ``profile`` in this test.

    Recovery rebuilds the runtime from the same profile, and every rebuilt
    runtime needs the *same* latch owner bound again (each runtime keeps its own
    owner slot, but the scheduler file is one per profile).  Looking it up by
    profile keeps that helper's signature stable across the modules that import
    it.

    ``required=False`` lets a caller that may not have built its profile through
    ``_build_paper`` ask without raising.
    """
    scheduler = _SCHEDULERS_BY_PROFILE.get(_profile_key(profile))
    if scheduler is None and required:
        raise AssertionError(
            f"no scheduler is bound to {profile} in this test; build it through _build_paper first"
        )
    return scheduler


@pytest.fixture(autouse=True)
def _close_bound_schedulers():
    """Every owned scheduler exits before the test's Lease is released."""
    try:
        yield
    finally:
        _close_schedulers()


class VirtualClock:
    def __init__(self, value="2026-09-14T18:01:00+08:00"):
        self.value = value

    def __call__(self):
        current = datetime.fromisoformat(self.value)
        return ClockReading(current, current, "SYNTHETIC")

    def commit_reading(self):
        return self()


class ModelHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        length = int(self.headers["Content-Length"])
        body = self.rfile.read(length)
        payload = json.loads(body)
        self.server.requests.append((self.path, self.headers, payload))
        binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
        task_id = binding["task_id"]
        if task_id in self.server.blocked:
            self.server.started.set()
            self.server.release.wait(timeout=3)
        action = self.server.actions.get(task_id, "HOLD")
        response = {
            "choices": [{"message": {"content": json.dumps({
                "task_id": task_id,
                "snapshot_id": binding["snapshot_id"],
                "strategy_version": binding["strategy_version"],
                "intents": [{
                    "instrument_id": instrument_id,
                    "action": action,
                    "rationale": "测试服务器按任务返回固定机制动作，不代表策略质量",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence": ["固定夹具不证明真实模型判断"],
                    "invalidation_conditions": ["输入快照或策略版本改变"],
                    **({"target_weight_bps": self.server.target_weights[task_id]}
                       if task_id in self.server.target_weights else {}),
                } for instrument_id in binding["instruments"]],
            }, ensure_ascii=False)}}],
            "usage": {"completion_tokens": 12},
        }
        raw = json.dumps(response, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@pytest.fixture
def model_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), ModelHandler)
    server.requests = []
    server.actions = {}
    server.target_weights = {}
    server.blocked = set()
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


def _profile(side):
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), side, "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-14", "2026-09-21", ("TOTAL",), ("total",))
    return FeeProfile(
        "runtime-fee-" + side + "@1", scope, "2026-09-14", "2026-09-21",
        "2026-09-14T17:00:00+08:00", ("TOTAL",), universe,
        (FeeLine("total", "TOTAL", Charge(("TOTAL",), Fixed("0.00"), Rounding("0.01", "EXACT"))),),
        (), Rounding("0.01", "EXACT"),
    )


def _policy(*, secondary=False):
    rules = [SimulationRule("CN.SH.600519", "10.00", "10.20", 100, 100, 200)]
    if secondary:
        rules.append(SimulationRule("CN.SZ.000001", "11.00", "11.20", 100, 100, 200))
    return SyntheticFinitePolicy(
        "runtime-policy@1", _profile("BUY"), _profile("SELL"),
        tuple(rules),
        "2026-09-14T17:00:00+08:00", "1.00",
    )


CALENDAR = ("2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19")


def _snapshot_payload():
    instruments = [
        {"instrument_id": "CN.SH.600519", "symbol": "600519.SH", "name": "合成沪市标的", "exchange": "SSE"},
        {"instrument_id": "CN.SZ.000001", "symbol": "000001.SZ", "name": "合成深市标的", "exchange": "SZSE"},
    ]
    raw = []
    adjusted = []
    for item, price in zip(instruments, ("10.00", "11.00"), strict=True):
        row = {
            "instrument_id": item["instrument_id"], "trade_date": "2026-09-14",
            "available_at": "2026-09-14T17:00:00+08:00",
            "open": price, "high": price, "low": price, "close": price, "volume": 10000,
        }
        raw.append(row)
        adjusted.append({**row, "adjustment_version": "SYN-QFQ@1"})
    return {
        "schema": SCHEMA_VERSION, "snapshot_id": "runtime-snapshot", "revision_id": "runtime-r1",
        "supersedes": None, "snapshot_at": "2026-09-14T18:00:00+08:00", "timezone": "Asia/Shanghai",
        "source": {"provider_id": "RUNTIME_FIXTURE", "origin": "OBSERVED", "locator": "do-not-open://fixture"},
        "instruments": instruments,
        "calendar": [
            {"exchange": exchange, "trade_date": "2026-09-14", "is_trading_day": True,
             "available_at": "2026-09-13T18:00:00+08:00"}
            for exchange in ("SSE", "SZSE")
        ],
        "prices": {"raw": raw, "research_adjusted": adjusted},
        "financials": [
            {"instrument_id": item["instrument_id"], "period_end": "2026-06-30",
             "published_at": "2026-08-30T18:00:00+08:00", "available_at": "2026-08-30T18:01:00+08:00",
             "fields": {"revenue": "100.00", "net_profit": "10.00"}}
            for item in instruments
        ],
        "event_responses": [
            {"instrument_id": item["instrument_id"], "status": "NO_EVENT",
             "available_at": "2026-09-14T18:00:00+08:00", "coverage_start": "2026-09-14",
             "coverage_end": "2026-09-14", "events": []}
            for item in instruments
        ],
    }


def _snapshot_bytes():
    return json.dumps(_snapshot_payload(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _event(target_date):
    return {
        "origin": "SYNTHETIC", "instrument_id": "CN.SH.600519", "target_date": target_date,
        "price_basis": "RAW", "policy_id": "runtime-policy@1",
        "available_at": target_date + "T16:00:00+08:00", "kind": "EVENT", "price": "10.00",
        "definition": "FIRST_COMPETITIVE_TRADE_OF_TARGET_DAY", "fee_resolution": "DETERMINED",
        "fee_parameters": {},
    }


def _build_paper(
    tmp_path, server_url, clock, *, calls=20, total="20", secondary=False,
    research_clock=None, decision_schema_version=1, valuation_resolver=None, origin="SYNTHETIC",
    schedule_manifest=None,
):
    profile = tmp_path / "paper-profile"
    profile.mkdir()
    budget_store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=_lease_support.for_path(profile / 'model-budget.sqlite3'))
    budget_store.register_grant(BudgetGrant(
        "runtime-model@1", 1, "runtime-model-account", BudgetKind.MODEL, "USD",
        Decimal(total), Decimal("1"), calls, 128,
        consumption_policy=ConsumptionPolicy.LIMITED,
    ))
    client = BudgetedModelClient(
        store=budget_store, grant_id="runtime-model@1",
        provider_config=LLMProviderConfig("openai-compatible", server_url, "fixture-model", "fixture-model", 30, 2),
        api_key="runtime-secret",
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "RUNTIME_TEST_SERVER"),
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    snapshots = SnapshotStore(profile / "imports", profile_lease=_lease_support.for_import_dir(profile / 'imports'))
    policy = _policy(secondary=secondary)
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
        calendars={"runtime-calendar@1": CALENDAR}, clock=clock,
    )
    ledger.initialize("runtime-paper", "10000.00", origin=origin)
    ledger.control("runtime-start", 0, "resume")
    coordinator = PaperCoordinator(
        ledger, profile / "jobs.sqlite3", profile_lease=ledger.profile_lease, valuation_resolver=valuation_resolver,
    )
    runtime = ApplicationRuntime(
        profile_dir=profile, snapshot_store=snapshots, budget_client=client,
        ledger=ledger, coordinator=coordinator, strategy_version="B-SYNTHETIC@1",
        research_clock=research_clock or (lambda: clock.value),
        decision_schema_version=decision_schema_version,
        valuation_resolver=valuation_resolver,
    )
    _bind_emergency_owner(runtime, profile, schedule_manifest)
    return runtime, profile, snapshots, client, budget_store, policy


def _bind_emergency_owner(runtime, profile, schedule_manifest=None):
    """Give the runtime the scheduler that owns the durable emergency latch.

    ``ApplicationRuntime`` refuses every trading-surface call -- and every
    research call that can reach one -- until an original ``PaperScheduler`` on
    the *same* Lease object is bound (``PAPER_EMERGENCY_STOP_OWNER_UNAVAILABLE``),
    because only the scheduler can answer whether the latch was pulled.  The
    fixtures used to stop at a bare runtime, so they measured a state the
    product never runs in: the guard fired before the assertion under test.

    A profile owns exactly one scheduler file, so a test that needs a different
    schedule passes ``schedule_manifest=`` here rather than creating a second
    scheduler: a second ``create`` raises ``SCHEDULER_ALREADY_EXISTS``, and
    binding another instance raises ``PAPER_EMERGENCY_STOP_OWNER_CONFLICT``.
    """
    if schedule_manifest is None:
        schedule_manifest = ScheduleManifest(
            schedule_id="runtime-chain-control",
            version=1,
            calendar_id="runtime-calendar@1",
            trading_days=CALENDAR,
            run_times=("10:00:00",),
            window_start="09:30:00",
            window_end="14:55:00",
            freeze_time="15:00:00",
        )
    scheduler = PaperScheduler.create(
        profile,
        profile_lease=_lease_support.at(profile),
        manifest=schedule_manifest,
        command_key="runtime-chain-control-create",
        runner=lambda _task: {},
    )
    _SCHEDULERS.append(scheduler)
    _BOUND_SCHEDULERS[id(runtime)] = scheduler
    _SCHEDULERS_BY_PROFILE[_profile_key(profile)] = scheduler
    runtime.bind_emergency_control_owner(scheduler)


def _research(runtime, snapshot, task, target):
    return runtime.research_snapshot(
        snapshot, task_id=task, expires_at=datetime.fromisoformat(target + "T09:15:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )


class SequenceResearchClock:
    def __init__(self, *values):
        self.values = list(values)
        self.calls = 0

    def __call__(self):
        value = self.values[min(self.calls, len(self.values) - 1)]
        self.calls += 1
        return datetime.fromisoformat(value)


@pytest.mark.parametrize(
    "current",
    ("2026-09-14T18:00:59+08:00", "2026-09-14T18:01:01+08:00"),
)
def test_bounded_research_clock_rejects_rollback_or_jump_before_model(
    model_server, tmp_path, current
):
    server, url = model_server
    clock = VirtualClock()
    research_clock = SequenceResearchClock(current, "2026-09-14T18:01:00+08:00")
    runtime, _, _, _, _, _ = _build_paper(
        tmp_path, url, clock, research_clock=research_clock
    )
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    with pytest.raises(ApplicationRuntimeError) as error:
        runtime.research_snapshot(
            snapshot,
            task_id="bounded-clock-rejected",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",),
            mode="PAPER",
            bounded_not_before="2026-09-14T18:01:00+08:00",
            bounded_not_after="2026-09-14T18:01:00+08:00",
        )
    assert error.value.code == "RESEARCH_CLOCK_OUTSIDE_BOUNDS"
    assert research_clock.calls == 1
    assert server.requests == []
    assert runtime.read_ledger()["orders"] == {}


def test_research_completion_clock_rollback_is_rejected_after_model(
    model_server, tmp_path
):
    server, url = model_server
    clock = VirtualClock()
    research_clock = SequenceResearchClock(
        "2026-09-14T18:01:00+08:00", "2026-09-13T00:00:00+08:00"
    )
    runtime, _, _, _, _, _ = _build_paper(
        tmp_path, url, clock, research_clock=research_clock
    )
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    with pytest.raises(ApplicationRuntimeError) as error:
        runtime.research_snapshot(
            snapshot,
            task_id="bounded-clock-frozen",
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",),
            mode="PAPER",
            bounded_not_before="2026-09-14T18:01:00+08:00",
            bounded_not_after="2026-09-14T18:01:00+08:00",
        )
    assert error.value.code == "RESEARCH_FAILED"
    assert "RESEARCH_CLOCK_ROLLBACK" in str(error.value)
    assert research_clock.calls == 2
    assert len(server.requests) == 1
    assert runtime.read_ledger()["orders"] == {}


def _accept(runtime, result, target):
    return runtime.accept_intent(
        result, instrument_id="CN.SH.600519", target_date=target,
        policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
    )


def test_full_http_research_budget_coordinator_ledger_action_sequence(model_server, tmp_path):
    server, url = model_server
    server.actions.update({"buy": "BUY", "add": "ADD", "reduce": "REDUCE", "exit": "EXIT", "hold": "HOLD"})
    clock = VirtualClock()
    runtime, profile, _, _, budget, _ = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)

    for task, target in (("buy", "2026-09-15"), ("add", "2026-09-16"), ("reduce", "2026-09-17"), ("exit", "2026-09-18")):
        result = _research(runtime, snapshot, task, target)
        assert result.intents[0].action == server.actions[task]
        assert result.provenance.model_origin == "TEST_SERVER"
        assert result.provenance.model_real_ai_verified is False
        accepted = _accept(runtime, result, target)
        assert accepted["state"] == "ACCEPTED"
        clock.value = target + "T16:01:00+08:00"
        assert runtime.confirm("confirm-" + task, accepted["order_id"], _event(target))["state"] == "FILLED"
        next_day = CALENDAR[CALENDAR.index(target) + 1]
        clock.value = target + "T18:00:00+08:00" if next_day == target else next_day + "T08:00:00+08:00"

    hold = _research(runtime, snapshot, "hold", "2026-09-19")
    assert _accept(runtime, hold, "2026-09-19")["state"] == "HOLD"
    state = runtime.read_ledger()
    assert sum(lot["quantity"] for lot in state["lots"]) == 0
    assert len(server.requests) == 5
    for _path, _headers, payload in server.requests:
        response_format = payload["response_format"]
        assert response_format["type"] == "json_schema"
        schema = response_format["json_schema"]["schema"]
        assert schema["additionalProperties"] is False
        assert schema["properties"]["intents"]["minItems"] == 1
    assert budget.state("runtime-model@1").used_calls == 5
    assert budget.reservation("runtime-model@1", "research:hold").status.value == "SUCCEEDED"
    assert runtime.status()["live_capability"] is False

    request_text = json.dumps(server.requests[0][2], ensure_ascii=False)
    assert "CN.SZ.000001" not in request_text
    assert str(profile) not in request_text
    assert "runtime-secret" not in request_text


def test_imported_unverified_snapshot_is_research_only(model_server, tmp_path):
    server, url = model_server
    server.actions["evaluation"] = "BUY"
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"))
    before = runtime.read_ledger()

    result = _research(runtime, snapshot, "evaluation", "2026-09-15")

    assert result.acceptable_for_paper is False
    assert result.provenance.data_origin == "IMPORTED_UNVERIFIED"
    with pytest.raises(ApplicationRuntimeError) as error:
        _accept(runtime, result, "2026-09-15")
    assert error.value.code == "IMPORTED_UNVERIFIED_RESEARCH_ONLY"
    assert runtime.read_ledger() == before


def test_pause_while_model_is_running_makes_late_result_ineligible_for_order(model_server, tmp_path):
    server, url = model_server
    server.actions["late"] = "BUY"
    server.blocked.add("late")
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)

    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(_research, runtime, snapshot, "late", "2026-09-15")
        assert server.started.wait(timeout=2)
        runtime.pause("pause-during-research")
        server.release.set()
        result = pending.result(timeout=3)

    with pytest.raises(ApplicationRuntimeError) as error:
        _accept(runtime, result, "2026-09-15")
    assert error.value.code == "LEDGER_CHANGED_DURING_RESEARCH"
    assert runtime.read_ledger()["orders"] == {}


def _tree_hashes(root: Path):
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*") if path.is_file()
        and path.name not in {LOCK_FILE_NAME, CHILD_FAMILY_FILE_NAME, PROFILE_RETIREMENT_FILE_NAME}
    }


def test_shadow_runtime_has_no_ledger_and_does_not_change_paper_files(model_server, tmp_path):
    server, url = model_server
    server.actions["shadow"] = "HOLD"
    clock = VirtualClock()
    paper, paper_profile, _, _, _, _ = _build_paper(tmp_path, url, clock)
    before = _tree_hashes(paper_profile)

    shadow_profile = tmp_path / "shadow-profile"
    shadow_profile.mkdir()
    budget = BudgetStore(shadow_profile / "budget.sqlite3", profile_lease=_lease_support.for_path(shadow_profile / 'budget.sqlite3'))
    budget.register_grant(BudgetGrant(
        "shadow-model@1", 1, "shadow-account", BudgetKind.MODEL, "USD",
        Decimal("2"), Decimal("1"), 2, 128,
        consumption_policy=ConsumptionPolicy.LIMITED,
    ))
    client = BudgetedModelClient(
        store=budget, grant_id="shadow-model@1",
        provider_config=LLMProviderConfig("openai-compatible", url, "fixture-model", "fixture-model", 30, 0),
        api_key=None, evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "SHADOW_TEST"),
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    shadow = ShadowResearchRuntime(
        profile_dir=shadow_profile, snapshot_store=SnapshotStore(shadow_profile / "imports", profile_lease=_lease_support.for_import_dir(shadow_profile / 'imports')),
        budget_client=client, strategy_version="B-SYNTHETIC@1", research_clock=lambda: clock.value,
    )
    snapshot = shadow.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)
    result = shadow.research_snapshot(
        snapshot, task_id="shadow", expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
        symbols=("600519.SH",), mode="SHADOW",
    )

    assert result.intents[0].action == "HOLD"
    assert result.acceptable_for_paper is False
    assert shadow.status()["ledger_capability"] is False
    assert not hasattr(shadow, "_ledger") and not hasattr(shadow, "_coordinator")
    assert _tree_hashes(paper_profile) == before
    assert paper.read_ledger()["orders"] == {}


def test_recreated_runtime_reads_same_durable_ledger_state(model_server, tmp_path):
    server, url = model_server
    server.actions["restart-buy"] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, _, policy = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)
    accepted = _accept(runtime, _research(runtime, snapshot, "restart-buy", "2026-09-15"), "2026-09-15")
    durable = runtime.read_ledger()

    reopened_ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
        calendars={"runtime-calendar@1": CALENDAR}, clock=clock,
    )
    reopened = ApplicationRuntime(
        profile_dir=profile, snapshot_store=snapshots, budget_client=client,
        ledger=reopened_ledger, coordinator=PaperCoordinator(reopened_ledger, profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease),
        strategy_version="B-SYNTHETIC@1", research_clock=lambda: clock.value,
    )
    assert reopened.read_ledger() == durable
    clock.value = "2026-09-15T16:01:00+08:00"
    confirmed = reopened.confirm("restart-confirm", accepted["order_id"], _event("2026-09-15"))
    assert confirmed["state"] == "FILLED"
    assert reopened.confirm("restart-confirm", accepted["order_id"], _event("2026-09-15")) == confirmed


def test_model_budget_exhaustion_does_not_block_local_tail(model_server, tmp_path):
    server, url = model_server
    server.actions.update({"one-call": "BUY", "over-budget": "HOLD"})
    clock = VirtualClock()
    runtime, _, _, _, budget, _ = _build_paper(tmp_path, url, clock, calls=1, total="1")
    snapshot = runtime.import_snapshot(_snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)
    accepted = _accept(runtime, _research(runtime, snapshot, "one-call", "2026-09-15"), "2026-09-15")

    with pytest.raises(ApplicationRuntimeError, match="RESEARCH_FAILED"):
        _research(runtime, snapshot, "over-budget", "2026-09-15")
    assert budget.state("runtime-model@1").remaining_calls == 0
    assert budget.reservation("runtime-model@1", "research:one-call").status.value == "SUCCEEDED"
    assert runtime.read_ledger()["orders"][accepted["order_id"]]["state"] == "ACCEPTED"

    clock.value = "2026-09-15T16:01:00+08:00"
    completed = runtime.confirm("tail-after-budget", accepted["order_id"], _event("2026-09-15"))
    assert completed["state"] == "FILLED"
    assert len(server.requests) == 1


def test_replaced_research_result_cannot_reuse_an_issued_result_id(model_server, tmp_path):
    server, url = model_server
    server.actions["signed-result"] = "BUY"
    clock = VirtualClock("2026-09-15T09:31:00+08:00")
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    def research_at_continuous(runtime, snapshot, task):
        return runtime.research_snapshot(
            snapshot, task_id=task,
            expires_at=datetime.fromisoformat("2026-09-15T10:00:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )

    issued = research_at_continuous(runtime, snapshot, "signed-result")
    forged_intent = replace(issued.intents[0], action="EXIT", rationale="caller-forged action")
    forged = replace(issued, intents=(forged_intent,))

    with pytest.raises(ApplicationRuntimeError) as error:
        _accept(runtime, forged, "2026-09-15")

    assert error.value.code == "UNTRUSTED_RESEARCH_RESULT"
    assert runtime.read_ledger()["orders"] == {}

    # A v2 task and intent are dataclasses with InitVar-backed compatibility
    # fields. Replacing either object must retain those values, and changing
    # only the signed target weight must invalidate the issued result.
    server.target_weights["forged-weight"] = 2500
    (tmp_path / "v2").mkdir()

    def controlled_marks(instrument_ids, target_date):
        state = v2_runtime._ledger.snapshot()
        rows = [{
            "instrument_id": symbol, "price": "10.00",
            "provider_id": "CONTROLLED_RUNTIME_MARKS", "price_basis": "RAW",
            "event_time": clock.value,
            "raw_row_digest": hashlib.sha256(symbol.encode()).hexdigest(),
        } for symbol in instrument_ids]
        unsigned = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"], "ledger_version": state["version"],
            "target_date": target_date, "provider_id": "CONTROLLED_RUNTIME_MARKS",
            "clock_origin": "CONTROLLED_TEST_CLOCK", "observed_at": clock.value,
            "instrument_ids": list(instrument_ids), "marks": rows,
        }
        return {
            **unsigned,
            "digest": hashlib.sha256(json.dumps(
                unsigned, sort_keys=True, separators=(",", ":"), allow_nan=False,
            ).encode()).hexdigest(),
        }

    v2_runtime, _, _, _, _, _ = _build_paper(
        tmp_path / "v2", url, clock, decision_schema_version=2,
        valuation_resolver=controlled_marks,
    )
    v2_snapshot = v2_runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    v2_issued = research_at_continuous(v2_runtime, v2_snapshot, "forged-weight")
    original_intent = v2_issued.intents[0]
    assert replace(v2_issued.task).decision_schema_version == 2
    assert replace(original_intent).decision_schema_version == 2
    assert replace(original_intent).target_weight_bps == 2500
    from copy import deepcopy
    from aq_next.runtime import ApplicationRuntime, research_result_payload

    encoded_v2 = research_result_payload(v2_issued)
    restored_v2 = ApplicationRuntime._decode_research_result(encoded_v2)
    assert restored_v2.task.decision_schema_version == 2
    assert restored_v2.intent_for("CN.SH.600519").target_weight_bps == 2500
    invalid_v2_payloads = []
    mixed_task = deepcopy(encoded_v2)
    mixed_task["task"].pop("decision_schema_version")
    invalid_v2_payloads.append(mixed_task)
    mixed_intent = deepcopy(encoded_v2)
    mixed_intent["intents"][0].pop("decision_schema_version")
    invalid_v2_payloads.append(mixed_intent)
    bool_weight = deepcopy(encoded_v2)
    bool_weight["intents"][0]["target_weight_bps"] = True
    invalid_v2_payloads.append(bool_weight)
    extra_key = deepcopy(encoded_v2)
    extra_key["intents"][0]["approved_quantity"] = 100
    invalid_v2_payloads.append(extra_key)
    for invalid in invalid_v2_payloads:
        with pytest.raises(ApplicationRuntimeError) as decode_error:
            ApplicationRuntime._decode_research_result(invalid)
        assert decode_error.value.code == "PAPER_SESSION_RECOVERY_FAILED"
    altered_intent = replace(original_intent, target_weight_bps=2501)
    assert (altered_intent.task_id, altered_intent.response_hash, altered_intent.action) == (
        original_intent.task_id, original_intent.response_hash, original_intent.action,
    )
    altered = replace(v2_issued, intents=(altered_intent,))
    with pytest.raises(ApplicationRuntimeError) as weight_error:
        _accept(v2_runtime, altered, "2026-09-15")
    assert weight_error.value.code == "UNTRUSTED_RESEARCH_RESULT"
    assert v2_runtime.read_ledger()["orders"] == {}


def test_v1_research_result_identity_keeps_legacy_golden_hashes():
    from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask
    from aq_next.runtime import (
        ResearchProvenance,
        RuntimeResearchResult,
        _canonical_value,
        _fingerprint,
        _research_result_fingerprint,
        _research_result_unsigned,
        research_result_payload,
    )

    task = ResearchTask(
        "golden-task", "golden-snapshot", "B@1", ("CN.SH.600000",), ("raw@1",),
        "2026-09-25T09:00:00+08:00", "2026-09-25T15:00:00+08:00", "SYNTHETIC",
    )
    intent = ResearchIntent(
        "golden-task", "golden-snapshot", "B@1", "CN.SH.600000", "HOLD",
        "bounded rationale", ("raw@1",), ("counter",), ("invalidate",),
        "2026-09-25T15:00:00+08:00", "a" * 64, "TEST_MODEL", "SYNTHETIC",
    )
    provenance = ResearchProvenance(
        "ref", "b" * 64, "SYNTHETIC", "SYNTHETIC", "TEST", "provider", "model",
        False, "c" * 64, ("raw@1",),
    )
    unsigned = RuntimeResearchResult(
        "", "PAPER", task, (intent,), provenance, True, 7,
        "2026-09-25T09:01:00+08:00",
    )
    result_id = _fingerprint(_canonical_value(_research_result_unsigned(unsigned)))
    assert result_id == "0b9426dc47b5d711397f39d7a8a3072ab90022305cdc5db39e3c03d3717f4611"
    from dataclasses import replace

    result = replace(unsigned, result_id=result_id)
    assert _research_result_fingerprint(result) == (
        "06d42e765933af92aa765e555c6b822b1747b9877f937ad97b7c35e1acc372ae"
    )
    payload = research_result_payload(result)
    assert "decision_schema_version" not in payload["task"]
    assert "decision_schema_version" not in payload["intents"][0]
    assert "target_weight_bps" not in payload["intents"][0]


def test_replaced_snapshot_cannot_self_promote_imported_data_to_synthetic(model_server, tmp_path):
    server, url = model_server
    server.actions["forged-snapshot"] = "BUY"
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    imported = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=False,
    )
    forged_source = replace(imported.source, origin=SourceOrigin.SYNTHETIC)
    forged = replace(imported, source=forged_source)

    with pytest.raises(ApplicationRuntimeError) as error:
        _research(runtime, forged, "forged-snapshot", "2026-09-15")

    assert error.value.code == "UNTRUSTED_SNAPSHOT"
    assert len(server.requests) == 0
    assert runtime.read_ledger()["orders"] == {}


def test_runtime_rejects_snapshot_store_root_rebinding_before_import(model_server, tmp_path):
    _, url = model_server
    clock = VirtualClock()
    runtime, _, snapshots, _, _, _ = _build_paper(tmp_path, url, clock)
    outside = tmp_path / "outside-imports"

    with pytest.raises(AttributeError):
        snapshots.import_dir = outside

    snapshots._import_dir = outside
    with pytest.raises(ApplicationRuntimeError) as error:
        runtime.import_snapshot(
            _snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )

    assert error.value.code == "SNAPSHOT_STORE_BINDING_CHANGED"
    assert not outside.exists()
    assert runtime.read_ledger()["orders"] == {}


def test_same_bytes_with_distinct_cutoffs_keep_independent_issuance_contexts(model_server, tmp_path):
    server, url = model_server
    server.actions.update({"cutoff-one": "HOLD", "cutoff-two": "HOLD"})
    clock = VirtualClock("2026-09-14T18:02:00+08:00")
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    first = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    second = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:01:00+08:00"),
        synthetic=True,
    )

    first_result = _research(runtime, first, "cutoff-one", "2026-09-15")
    second_result = _research(runtime, second, "cutoff-two", "2026-09-15")
    assert first_result.provenance.snapshot_ref != second_result.provenance.snapshot_ref
    assert first_result.provenance.snapshot_content_hash == second_result.provenance.snapshot_content_hash

    forged = replace(first, knowledge_cutoff=second.knowledge_cutoff)
    with pytest.raises(ApplicationRuntimeError) as error:
        _research(runtime, forged, "forged-cutoff", "2026-09-15")
    assert error.value.code == "UNTRUSTED_SNAPSHOT"


def test_pause_resume_cannot_reuse_unsubmitted_sibling_intent(model_server, tmp_path):
    server, url = model_server
    server.actions["two-symbols"] = "BUY"
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock, secondary=True)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    result = runtime.research_snapshot(
        snapshot, task_id="two-symbols", expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
        symbols=("600519.SH", "000001.SZ"), mode="PAPER",
    )
    first = runtime.accept_intent(
        result, instrument_id="CN.SH.600519", target_date="2026-09-15",
        policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
    )
    runtime.pause("between-symbols-pause")
    resumed = runtime.resume("between-symbols-resume")
    assert runtime.resume("between-symbols-resume") == resumed

    with pytest.raises(ApplicationRuntimeError) as error:
        runtime.accept_intent(
            result, instrument_id="CN.SZ.000001", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
    assert error.value.code == "ACCEPTANCE_NOT_COMMITTED"

    # The exact already-submitted command can only replay its prior result.
    assert runtime.accept_intent(
        result, instrument_id="CN.SH.600519", target_date="2026-09-15",
        policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
    ) == first
    with pytest.raises(ApplicationRuntimeError) as changed:
        runtime.accept_intent(
            result, instrument_id="CN.SH.600519", target_date="2026-09-16",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
    assert changed.value.code in {"TARGET_BINDING_MISMATCH", "ACCEPTANCE_REPLAY_CONFLICT"}


def test_acceptance_version_is_checked_inside_coordinator_and_ledger(model_server, tmp_path, monkeypatch):
    server, url = model_server
    server.actions["atomic-version"] = "BUY"
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    result = _research(runtime, snapshot, "atomic-version", "2026-09-15")
    entered = threading.Event()
    release = threading.Event()
    original_plan = runtime._coordinator._plan

    def delayed_plan(*args, **kwargs):
        entered.set()
        assert release.wait(timeout=2)
        return original_plan(*args, **kwargs)

    monkeypatch.setattr(runtime._coordinator, "_plan", delayed_plan)
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(_accept, runtime, result, "2026-09-15")
        assert entered.wait(timeout=2)
        version = runtime._ledger.snapshot()["version"]
        runtime._ledger.control("external-pause", version, "pause")
        version = runtime._ledger.snapshot()["version"]
        runtime._ledger.control("external-resume", version, "resume")
        release.set()
        with pytest.raises(LedgerError) as error:
            pending.result(timeout=3)
        assert error.value.code == "RESEARCH_VERSION_CONFLICT"

    assert runtime.read_ledger()["orders"] == {}


def test_external_controls_after_submit_are_not_absorbed_as_sibling_version(model_server, tmp_path, monkeypatch):
    server, url = model_server
    server.actions["post-submit-controls"] = "BUY"
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock, secondary=True)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True,
    )
    result = runtime.research_snapshot(
        snapshot, task_id="post-submit-controls",
        expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
        symbols=("600519.SH", "000001.SZ"), mode="PAPER",
    )
    original_submit = runtime._coordinator.submit_intent

    def submit_then_external_controls(*args, **kwargs):
        accepted = original_submit(*args, **kwargs)
        version = runtime._ledger.snapshot()["version"]
        runtime._ledger.control("post-submit-pause", version, "pause")
        version = runtime._ledger.snapshot()["version"]
        runtime._ledger.control("post-submit-resume", version, "resume")
        return accepted

    monkeypatch.setattr(runtime._coordinator, "submit_intent", submit_then_external_controls)
    first = runtime.accept_intent(
        result, instrument_id="CN.SH.600519", target_date="2026-09-15",
        policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
    )
    assert first["version"] == 2
    assert runtime.read_ledger()["version"] == 4

    with pytest.raises(ApplicationRuntimeError) as error:
        runtime.accept_intent(
            result, instrument_id="CN.SZ.000001", target_date="2026-09-15",
            policy_id="runtime-policy@1", calendar_id="runtime-calendar@1",
        )
    assert error.value.code == "ACCEPTANCE_NOT_COMMITTED"


def test_post_commit_acceptance_error_reconciles_exact_receipt_without_second_order(
    model_server, tmp_path, monkeypatch,
):
    server, url = model_server
    server.actions["lost-accept-receipt"] = "BUY"
    clock = VirtualClock()
    runtime, _, _, _, _, _ = _build_paper(tmp_path, url, clock)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=True,
    )
    result = _research(runtime, snapshot, "lost-accept-receipt", "2026-09-15")
    original_submit = runtime._coordinator.submit_intent
    lost = False

    def commit_then_lose_receipt(*args, **kwargs):
        nonlocal lost
        receipt = original_submit(*args, **kwargs)
        if not lost:
            lost = True
            raise LedgerError("INJECTED_POST_COMMIT_FAILURE")
        return receipt

    monkeypatch.setattr(runtime._coordinator, "submit_intent", commit_then_lose_receipt)
    accepted = _accept(runtime, result, "2026-09-15")

    assert accepted["state"] == "ACCEPTED"
    assert len(runtime.read_ledger()["orders"]) == 1
    assert _accept(runtime, result, "2026-09-15") == accepted
    assert len(runtime.read_ledger()["orders"]) == 1


# Real original stores and controlled research/market inputs. No external model
# or source is used; only the original Ledger transactions create financial facts.
def _feedback_team_factory(store, clock, client):
    import test_research_team_v2_five_roles as team_fixtures
    from test_paper_team_runtime_v2 import _TeamFactory
    from test_research_team_runtime import FakeRoleRouter

    factory = _TeamFactory(store)
    prepare = factory.prepare

    def prepare_with_transport(*args, **kwargs):
        factory.binding_reading = clock()
        factory.completion_readings = (clock(),) * 5
        context = prepare(*args, **kwargs)
        router = FakeRoleRouter(
            store, lambda request_id, messages, response_format: client.complete(
                request_id, messages, response_format=response_format,
            ),
            run_id=context.binding["run_id"],
        )
        complete_role = router.complete_role

        def complete_with_clock(*role_args, **role_kwargs):
            with pytest.MonkeyPatch.context() as scoped:
                scoped.setattr(team_fixtures, "NOW", clock.value)
                scoped.setattr(team_fixtures, "DONE", clock.value)
                scoped.setattr(team_fixtures, "TASK_EXPIRES", context.binding["expires_at"])
                return complete_role(*role_args, **role_kwargs)

        router.complete_role = complete_with_clock
        context.runner._role_router = router
        return context

    factory.prepare = prepare_with_transport
    return factory


def _feedback_news(runtime):
    original_evidence = runtime._evidence

    def evidence_with_news(snapshot, instruments):
        evidence, refs = original_evidence(snapshot, instruments)
        for instrument_id in instruments:
            ref = "feedback-controlled-news:" + instrument_id
            evidence["entries"].append({
                "evidence_ref": ref, "kind": "NEWS_ANNOUNCEMENT", "instrument_id": instrument_id,
                "value": {"status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                          "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": []},
            })
            refs += (ref,)
        return evidence, refs

    runtime._evidence = evidence_with_news


def _feedback_runtime(tmp_path, *, account="feedback-account", partial=False, team_v2=False):
    from aq_next.paper_session import create_paper_runtime
    from aq_next.research.team_records import TeamRecordStore
    from test_research_team_runtime import StubBudgetClient, _team_response
    from test_paper_team_runtime_v2 import _CONFIG_DIGEST

    profile = tmp_path / account
    profile.mkdir()
    lease = _lease_support.at(profile)
    class FeedbackClock(VirtualClock):
        def __call__(self):
            current = datetime.fromisoformat(self.value)
            return ClockReading(current, current, "CONTROLLED_PARTIAL_CLOCK")

    clock = FeedbackClock()
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config
    from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
    from aq_next.persistence.ledger import (
        ORDER_CUMULATIVE_GROSS_FEE_DELTA, PAPER_MINUTE_PARTICIPATION,
        PAPER_PARTIAL_FILL, PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    )
    policy = paper_default_policy_from_config(
        policy_id="runtime-policy@1", known_at="2026-09-14T00:00:00+08:00",
        instruments=("CN.SH.600519",), lower="0.01", upper="100000.00",
        max_position_lots=8, max_cash_fraction="1.00", max_order_quantity=300,
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT, partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION, participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )
    ledger = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=lease,
                             policies={policy.policy_id: policy}, calendars={"runtime-calendar@1": CALENDAR},
                             clock=clock)
    ledger.initialize(account, "10000.00", origin="PAPER_DEFAULT")
    ledger.bind_execution_policy("feedback-bind", 0, policy=policy,
                                 calendar_id="runtime-calendar@1", calendar_days=CALENDAR)
    ledger.control("feedback-start", ledger.snapshot()["version"], "resume")
    from test_paper_partial_coordinator_v6 import _valuation_resolver
    valuation_resolver = _valuation_resolver(ledger, clock)
    coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=lease,
                                   price_resolver=lambda *_: "10.00", valuation_resolver=valuation_resolver)
    snapshots = SnapshotStore(profile / "imports", profile_lease=lease)
    def feedback_response(request_id, messages, response_format):
        response = json.loads(_team_response(request_id, messages, response_format))
        for intent in response.get("intents", []):
            intent["target_weight_bps"] = 3000 if partial else 1000
        return json.dumps(response)

    client = StubBudgetClient(responder=feedback_response)
    client.prompts = []
    original = client.complete

    def capture(request_id, messages, **kwargs):
        client.prompts.append(messages)
        return original(request_id, messages, **kwargs)

    client.complete = capture
    team_store = TeamRecordStore(profile, profile_lease=lease)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(BudgetGrant("feedback-model@1", 1, account, BudgetKind.MODEL, "USD",
                                      Decimal("20"), Decimal("1"), 20, 128))
    budget_client = BudgetedModelClient(
        store=budget, grant_id="feedback-model@1",
        provider_config=LLMProviderConfig("openai-compatible", "http://127.0.0.1:1/v1",
                                           "fixture-model", "fixture-model", 30, 2),
        api_key=None, evidence=client._evidence,
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    team_options = {"team_runner_factory": _feedback_team_factory(team_store, clock, client),
                    "team_record_store": team_store, "decision_schema_version": 2,
                    "valuation_resolver": valuation_resolver}
    if team_v2:
        from test_paper_team_runtime_v2 import _TeamFactory
        client = budget_client
        factory = _TeamFactory(
            team_store, binding_reading=ClockReading(
                datetime.fromisoformat("2026-09-15T10:00:01+08:00"),
                datetime.fromisoformat("2026-09-15T10:00:02+08:00"), "CONTROLLED_PARTIAL_CLOCK",
            ), completion_readings=tuple(ClockReading(
                datetime.fromisoformat(f"2026-09-15T10:00:{second:02d}+08:00"),
                datetime.fromisoformat(f"2026-09-15T10:00:{second + 1:02d}+08:00"), "CONTROLLED_PARTIAL_CLOCK",
            ) for second in (11, 13, 15, 17, 19)),
        )
        team_options = {"team_runner_factory": factory, "team_record_store": team_store,
                        "decision_schema_version": 2, "valuation_resolver": valuation_resolver}
    runtime = create_paper_runtime(
        profile_dir=profile, profile_lease=lease, snapshot_store=snapshots, budget_client=budget_client,
        ledger=ledger, coordinator=coordinator, strategy_version="B-SYNTHETIC@1",
        configuration_digest=_CONFIG_DIGEST, research_clock=lambda: clock.value, **team_options,
    )
    if not team_v2:
        _feedback_news(runtime)
    _bind_emergency_owner(runtime, profile)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=False, source_origin=SourceOrigin.OBSERVED_FREE,
    )  # Controlled bytes enter the original Paper input contract; no source is queried.
    return runtime, snapshot, clock, policy, client


def _feedback_reopen(runtime, clock, policy, client, *, defer_repairs=False, cold=False):
    from aq_next.paper_session import recover_paper_runtime
    from aq_next.research.team_records import TeamRecordStore
    from test_paper_team_runtime_v2 import _CONFIG_DIGEST
    from test_paper_partial_coordinator_v6 import _valuation_resolver

    profile, lease = runtime._profile_dir, runtime.profile_lease
    if cold:
        scheduler_for(profile).close()
        lease.close()
        lease = _lease_support.at(profile)
    ledger = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=lease,
                             policies={policy.policy_id: policy}, calendars={"runtime-calendar@1": CALENDAR},
                             clock=clock)
    valuation_resolver = _valuation_resolver(ledger, clock)

    store = TeamRecordStore(profile, profile_lease=lease)
    budget_client = BudgetedModelClient(
        store=BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease), grant_id="feedback-model@1",
        provider_config=LLMProviderConfig("openai-compatible", "http://127.0.0.1:1/v1",
                                           "fixture-model", "fixture-model", 30, 2),
        api_key=None, evidence=client._evidence,
        request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
    )
    reopened = recover_paper_runtime(
        profile_dir=profile, profile_lease=lease,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease), budget_client=budget_client,
        ledger=ledger, coordinator=PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=lease,
                                                   valuation_resolver=valuation_resolver),
        strategy_version="B-SYNTHETIC@1", configuration_digest=_CONFIG_DIGEST,
        research_clock=lambda: clock.value, defer_repairs=defer_repairs,
        team_runner_factory=_feedback_team_factory(store, clock, client), team_record_store=store,
        decision_schema_version=2, valuation_resolver=valuation_resolver,
    )
    _feedback_news(reopened)
    if cold:
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _task: {})
        _SCHEDULERS.append(scheduler)
        _SCHEDULERS_BY_PROFILE[_profile_key(profile)] = scheduler
    reopened.bind_emergency_control_owner(scheduler_for(profile))
    return reopened


def _feedback_buy(runtime, snapshot, *, task="feedback-buy", target="2026-09-15"):
    runtime._ledger.clock.value = target + "T10:00:00+08:00"
    result = runtime.research_snapshot(
        snapshot, task_id=task, expires_at=datetime.fromisoformat(target + "T10:05:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )
    accepted = _accept(runtime, result, target)
    lesson = runtime._knowledge_store.recall(["CN.SH.600519"])[0]
    assert lesson["outcomes"] == []  # ACCEPTED is not a fill.
    return result, accepted, lesson


def _feedback_event(runtime, clock, order_id, day, *, price="10.00"):
    from test_paper_partial_coordinator_v6 import _bar

    order = runtime.read_ledger()["orders"][order_id]
    policy = runtime._ledger.policies[order["terms"]["policy_id"]]
    evidence = _bar(policy, order, volume=1000, price=price, index=1, day=day)
    clock.value = evidence["available_at"]
    return evidence


def test_feedback_confirmed_fill_reaches_next_research_and_reopens_without_trade(tmp_path, monkeypatch):
    runtime, snapshot, clock, policy, client = _feedback_runtime(tmp_path)
    result, accepted, lesson = _feedback_buy(runtime, snapshot)
    evidence = _feedback_event(runtime, clock, accepted["order_id"], "2026-09-15")
    receipt = runtime.confirm("feedback-fill", accepted["order_id"], evidence)
    rows = runtime._knowledge_store.outcomes_for(lesson["lesson_id"])
    assert len(rows) == 1, runtime.status()["research_feedback"]
    row, detail = rows[0], rows[0]["detail"]
    assert row["outcome"] == "FILL_CONFIRMED" and row["realized_pnl"] is None
    assert detail["account_id"] == "feedback-account"
    assert detail["research_result_id"] == result.result_id and detail["run_id"] == lesson["run_id"]
    assert detail["intent_response_hash"] == result.intents[0].response_hash
    assert detail["order_id"] == accepted["order_id"] and detail["quantity"] == 100
    assert detail["fees"] == receipt["result"]["fees"] and "realized_pnl" in detail["unknown_fields"]
    assert detail["ledger_origin"] == "PAPER_DEFAULT" and detail["execution_mode"] == "PAPER_SIMULATION"
    financial = runtime.read_ledger()
    calls = len(client.calls)
    with monkeypatch.context() as scoped:
        scoped.setattr(PaperLedgerStore, "_command", lambda *_args, **_kwargs: pytest.fail("feedback replay wrote Ledger"))
        assert runtime.confirm("feedback-fill", accepted["order_id"], evidence) == receipt
        reopened = _feedback_reopen(runtime, clock, policy, client, cold=True)
        assert reopened.confirm("feedback-fill", accepted["order_id"], evidence) == receipt
        assert reopened.read_ledger() == financial
        assert reopened._knowledge_store.outcomes_for(lesson["lesson_id"]) == rows
    assert len(client.calls) == calls
    clock.value = "2026-09-16T10:00:00+08:00"
    issued = reopened.import_snapshot(_snapshot_bytes(),
                                     cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"), synthetic=True)
    reopened.research_snapshot(
        issued, task_id="feedback-next", expires_at=datetime.fromisoformat("2026-09-16T10:05:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )
    bindings = [json.loads(messages[1]["content"].split("\n", 1)[0]) for messages in client.prompts]
    next_prompt = next(binding for binding in reversed(bindings) if binding["role_id"] == "synthesizer")
    assert next_prompt["past_lessons"][0]["outcomes"] == list(rows)


@pytest.mark.parametrize("committed_before_error", [False, True])
def test_feedback_write_failure_keeps_fill_receipt_and_repairs_after_reopen(tmp_path, monkeypatch, committed_before_error):
    from aq_next.persistence.knowledge import KnowledgeStore

    runtime, snapshot, clock, policy, client = _feedback_runtime(tmp_path)
    _result, accepted, lesson = _feedback_buy(runtime, snapshot)
    original = KnowledgeStore.record_outcome

    def unavailable(self, **kwargs):
        if committed_before_error:
            original(self, **kwargs)
        raise OSError("controlled knowledge append unavailable")

    evidence = _feedback_event(runtime, clock, accepted["order_id"], "2026-09-15")
    with monkeypatch.context() as scoped:
        scoped.setattr(KnowledgeStore, "record_outcome", unavailable)
        receipt = runtime.confirm("feedback-lost-write", accepted["order_id"], evidence)
        assert receipt["state"] == "FILLED"
        assert runtime.status()["research_feedback"]["status"] == "PENDING"
        assert len(runtime._knowledge_store.outcomes_for(lesson["lesson_id"])) == int(committed_before_error)
        financial = runtime.read_ledger()
        assert runtime.confirm("feedback-lost-write", accepted["order_id"], evidence) == receipt
        assert runtime.read_ledger() == financial
    reopened = _feedback_reopen(runtime, clock, policy, client, defer_repairs=True)
    assert len(reopened._knowledge_store.outcomes_for(lesson["lesson_id"])) == int(committed_before_error)
    with monkeypatch.context() as scoped:
        scoped.setattr(PaperLedgerStore, "_command", lambda *_args, **_kwargs: pytest.fail("repair resubmitted a trade"))
        reopened._finalize_recovery_repairs()
        assert reopened.status()["research_feedback"]["status"] == "CURRENT"
        assert len(reopened._knowledge_store.outcomes_for(lesson["lesson_id"])) == 1
        assert reopened.read_ledger() == financial


@pytest.mark.parametrize("busy", ["sqlite_writer", "profile_gate"])
def test_busy_feedback_returns_committed_fill_and_repairs_from_session(tmp_path, monkeypatch, busy):
    runtime, snapshot, clock, policy, client = _feedback_runtime(tmp_path)
    _, accepted, lesson = _feedback_buy(runtime, snapshot)
    evidence = _feedback_event(runtime, clock, accepted["order_id"], "2026-09-15")
    store = runtime._knowledge_store
    committed, held, release = threading.Event(), threading.Event(), threading.Event()

    def hold_knowledge():
        assert committed.wait(10)
        if busy == "profile_gate":
            with runtime.profile_lease.operation(), runtime.profile_lease.sqlite_connection_scope(target=store.path):
                held.set()
                release.wait(10)
        else:
            db = sqlite3.connect(store.path)
            try:
                db.execute("BEGIN IMMEDIATE")
                held.set()
                release.wait(10)
            finally:
                db.close()

    project = runtime._sync_research_feedback
    elapsed = []

    def project_with_contention(**kwargs):
        committed.set()
        assert held.wait(5)
        start = time.monotonic()
        project(**kwargs)
        elapsed.append(time.monotonic() - start)

    with ThreadPoolExecutor(max_workers=1) as executor:
        owner = executor.submit(hold_knowledge)
        try:
            with monkeypatch.context() as scoped:
                scoped.setattr(runtime, "_sync_research_feedback", project_with_contention)
                receipt = runtime.confirm("busy-feedback-fill", accepted["order_id"], evidence)
        finally:
            release.set()
        owner.result()
    assert elapsed[0] < 2.0
    assert receipt["state"] == "FILLED"
    assert runtime.status()["research_feedback"]["status"] == "PENDING"
    assert store.outcomes_for(lesson["lesson_id"]) == ()
    financial = runtime.read_ledger()
    reopened = _feedback_reopen(runtime, clock, policy, client, cold=True)
    assert reopened.status()["research_feedback"]["status"] == "CURRENT"
    assert len(reopened._knowledge_store.outcomes_for(lesson["lesson_id"])) == 1
    assert reopened.confirm("busy-feedback-fill", accepted["order_id"], evidence) == receipt
    assert reopened.read_ledger() == financial


def test_feedback_partial_fills_and_manual_order_never_duplicate_or_share_lesson(tmp_path):
    from test_paper_partial_coordinator_v6 import _bar

    runtime, snapshot, clock, policy, client = _feedback_runtime(tmp_path, partial=True)
    clock.value = "2026-09-15T10:00:00+08:00"
    result = runtime.research_snapshot(
        snapshot, task_id="feedback-partial", expires_at=datetime.fromisoformat("2026-09-15T10:05:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )
    accepted = _accept(runtime, result, "2026-09-15")
    lesson = runtime._knowledge_store.recall(["CN.SH.600519"])[0]
    assert lesson["outcomes"] == []
    before_lesson = {key: value for key, value in lesson.items() if key != "outcomes"}
    order_id = accepted["order_id"]
    for index, volume in enumerate((1000, 2000)):
        order = runtime.read_ledger()["orders"][order_id]
        evidence = _bar(policy, order, volume=volume, price="10.00", index=index + 1, day="2026-09-15")
        clock.value = evidence["available_at"]
        receipt = runtime.confirm(f"feedback-partial-{index}", order_id, evidence)
        assert receipt["state"] == ("PARTIALLY_FILLED" if index == 0 else "FILLED")
        state = runtime.read_ledger()
        rows = runtime._knowledge_store.outcomes_for(lesson["lesson_id"])
        assert len(rows) == index + 1, runtime.status()["research_feedback"]
        assert runtime.confirm(f"feedback-partial-{index}", order_id, evidence) == receipt
        assert runtime.read_ledger() == state
        if index == 0:
            no_fill = runtime.confirm("feedback-repeated-bar", order_id, evidence)
            assert no_fill["result"]["fill_quantity"] == 0
            assert runtime._knowledge_store.outcomes_for(lesson["lesson_id"]) == rows
        runtime = _feedback_reopen(runtime, clock, policy, client)
        assert runtime._knowledge_store.outcomes_for(lesson["lesson_id"]) == rows
    fills = state["orders"][order_id]["fill_progress"]["fills"]
    assert [row["detail"]["quantity"] for row in rows] == [fill["quantity"] for fill in fills]
    assert [row["detail"]["fees"] for row in rows] == [fill["fees"] for fill in fills]
    assert all(row["realized_pnl"] is None for row in rows)
    assert runtime._knowledge_store.lesson_for(run_id=lesson["run_id"], instrument_id="CN.SH.600519",
                                              response_hash=result.intents[0].response_hash) == before_lesson
    manual = runtime.submit_manual_order(command_key="feedback-manual", instrument_id="CN.SH.600519",
                                         side="BUY", quantity=100, limit_price="10.00",
                                         policy_id=policy.policy_id, calendar_id="runtime-calendar@1")
    manual_order = runtime.read_ledger()["orders"][manual["order_id"]]
    evidence = _bar(policy, manual_order, volume=1000, price="10.00", index=4, day="2026-09-15")
    clock.value = evidence["available_at"]
    assert runtime.confirm("feedback-manual-fill", manual["order_id"], evidence)["state"] == "FILLED"
    assert runtime._knowledge_store.outcomes_for(lesson["lesson_id"]) == rows


def test_feedback_account_and_response_binding_and_unknown_receipts(tmp_path, monkeypatch):
    from aq_next.persistence.knowledge import KnowledgeStore

    a, snap_a, clock_a, _policy_a, _client_a = _feedback_runtime(tmp_path, account="feedback-a")
    b, snap_b, clock_b, _policy_b, _client_b = _feedback_runtime(tmp_path, account="feedback-b")
    result_a, accepted_a, lesson_a = _feedback_buy(a, snap_a)
    result_b, accepted_b, lesson_b = _feedback_buy(b, snap_b)
    # Same controlled task/answer/order IDs across two accounts must remain isolated.
    assert accepted_a["order_id"] == accepted_b["order_id"]
    other_answer = a._knowledge_store.record_lesson(
        run_id=lesson_a["run_id"], instrument_id="CN.SH.600519", response_hash="different-answer",
        snapshot_hash=lesson_a["snapshot_hash"], strategy_version=lesson_a["strategy_version"], action="SELL",
        rationale="a different response is not this fill", created_at=lesson_a["created_at"],
    )
    evidence_a = _feedback_event(a, clock_a, accepted_a["order_id"], "2026-09-15")
    evidence_b = _feedback_event(b, clock_b, accepted_b["order_id"], "2026-09-15")
    original_receipt = a._ledger.command_receipt
    with monkeypatch.context() as scoped:
        def unknown(key, **kwargs):
            receipt = original_receipt(key, **kwargs)
            return {**receipt, "status": "UNVERIFIED"} if key == "feedback-a-fill" else receipt
        scoped.setattr(a._ledger, "command_receipt", unknown)
        filled = a.confirm("feedback-a-fill", accepted_a["order_id"], evidence_a)
        assert filled["state"] == "FILLED"
        assert a._knowledge_store.summary()["outcomes"] == 0
        assert a.status()["research_feedback"]["status"] == "PENDING"
    financial = a.read_ledger()
    from aq_next.research.team_records import TeamRecordStore
    with monkeypatch.context() as scoped:
        scoped.setattr(KnowledgeStore, "lesson_for", lambda *_args, **_kwargs: None)
        a._sync_research_feedback()
        assert a.status()["research_feedback"]["status"] == "PENDING"
        assert a._knowledge_store.summary()["outcomes"] == 0
    with monkeypatch.context() as scoped:
        scoped.setattr(TeamRecordStore, "get_binding", lambda *_args, **_kwargs: None)
        a._sync_research_feedback()
        assert a.status()["research_feedback"]["status"] == "PENDING"
        assert a._knowledge_store.summary()["outcomes"] == 0
    for field, wrong in (("status", "ABSENT"), ("action", "CANCEL")):
        with monkeypatch.context() as scoped:
            def mismatched(key, **kwargs):
                receipt = original_receipt(key, **kwargs)
                return {**receipt, field: wrong} if key == "feedback-a-fill" else receipt
            scoped.setattr(a._ledger, "command_receipt", mismatched)
            a._sync_research_feedback()
            assert a.status()["research_feedback"]["status"] == "PENDING"
            assert a._knowledge_store.summary()["outcomes"] == 0
    a._sync_research_feedback()
    assert a.read_ledger() == financial
    assert a._knowledge_store.outcomes_for(other_answer.lesson_id) == ()
    assert b._knowledge_store.outcomes_for(lesson_b["lesson_id"]) == ()
    assert a._knowledge_store.outcomes_for(lesson_a["lesson_id"])[0]["detail"]["account_id"] == "feedback-a"
    with monkeypatch.context() as scoped:
        scoped.setattr(a, "_knowledge_store", b._knowledge_store)
        a._sync_research_feedback()
        assert a.status()["research_feedback"]["status"] == "PENDING"
        assert b._knowledge_store.summary()["outcomes"] == 0
    assert b.confirm("feedback-b-fill", accepted_b["order_id"], evidence_b)["state"] == "FILLED"
    assert b._knowledge_store.outcomes_for(lesson_b["lesson_id"])[0]["detail"]["account_id"] == "feedback-b"
    with pytest.raises(ApplicationRuntimeError, match="KNOWLEDGE_PROFILE_BINDING_INVALID"):
        ApplicationRuntime(profile_dir=a._profile_dir, snapshot_store=a._snapshot_store, budget_client=a._budget_client,
                           ledger=a._ledger, coordinator=PaperCoordinator(a._ledger, a._profile_dir / "jobs.sqlite3",
                                                                        profile_lease=a.profile_lease),
                           strategy_version="B-SYNTHETIC@1", research_clock=lambda: clock_a.value,
                           knowledge_store=KnowledgeStore(b._profile_dir, profile_lease=b.profile_lease))


def test_feedback_v2_original_five_role_journal_binds_fill(tmp_path, monkeypatch):
    import test_research_team_v2_five_roles as team_fixtures
    from test_paper_partial_coordinator_v6 import _bar

    monkeypatch.setattr(team_fixtures, "NOW", "2026-09-15T10:00:02+08:00")
    monkeypatch.setattr(team_fixtures, "DONE", "2026-09-15T10:00:10+08:00")
    monkeypatch.setattr(team_fixtures, "TASK_EXPIRES", "2026-09-15T10:05:00+08:00")
    runtime, snapshot, clock, policy, _client = _feedback_runtime(tmp_path, partial=True, team_v2=True)
    clock.value = "2026-09-15T10:00:00+08:00"
    original_evidence = runtime._evidence

    def controlled_news(snapshot, instruments):
        evidence, refs = original_evidence(snapshot, instruments)
        for instrument_id in instruments:
            ref = "feedback-controlled-news:" + instrument_id
            evidence["entries"].append({"evidence_ref": ref, "kind": "NEWS_ANNOUNCEMENT",
                                        "instrument_id": instrument_id, "value": {
                                            "status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                                            "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": [],
                                        }})
            refs += (ref,)
        return evidence, refs

    monkeypatch.setattr(runtime, "_evidence", controlled_news)
    result = runtime.research_snapshot(snapshot, task_id="feedback-v2", symbols=("600519.SH",), mode="PAPER",
                                       expires_at=datetime.fromisoformat("2026-09-15T10:05:00+08:00"))
    clock.value = result.research_completed_at
    accepted = _accept(runtime, result, "2026-09-15")
    assert accepted["state"] == "ACCEPTED"
    order = runtime.read_ledger()["orders"][accepted["order_id"]]
    evidence = _bar(policy, order, volume=10000, price="10.00", index=1, day="2026-09-15")
    clock.value = evidence["available_at"]
    receipt = runtime.confirm("feedback-v2-fill", accepted["order_id"], evidence)
    assert receipt["state"] == "FILLED"
    lesson = runtime._knowledge_store.recall(["CN.SH.600519"])[0]
    assert len(lesson["outcomes"]) == 1, runtime.status()["research_feedback"]
    assert lesson["outcomes"][0]["detail"]["run_id"] == result.team_run_id
    assert lesson["outcomes"][0]["detail"]["research_result_id"] == result.result_id


def test_feedback_sell_projects_each_fill_pnl_without_rewriting_buy_lesson(tmp_path):
    from test_paper_partial_coordinator_v6 import _bar

    runtime, snapshot, clock, policy, client = _feedback_runtime(tmp_path, partial=True)
    _result, buy, lesson = _feedback_buy(runtime, snapshot)
    buy_order = runtime.read_ledger()["orders"][buy["order_id"]]
    evidence = _bar(policy, buy_order, volume=3000, price="10.00", index=1, day="2026-09-15")
    clock.value = evidence["available_at"]
    runtime.confirm("feedback-buy-before-sell", buy["order_id"], evidence)
    original_buy_outcomes = runtime._knowledge_store.outcomes_for(lesson["lesson_id"])
    responder = client._responder

    def exit_response(request_id, messages, response_format):
        response = json.loads(responder(request_id, messages, response_format))
        if "intents" in response:
            for item in response["intents"]:
                item["action"] = "EXIT"
                item["target_weight_bps"] = 0
        return json.dumps(response)

    client._responder = exit_response
    clock.value = "2026-09-16T10:00:00+08:00"
    sell_result = runtime.research_snapshot(
        snapshot, task_id="feedback-exit", expires_at=datetime.fromisoformat("2026-09-16T10:05:00+08:00"),
        symbols=("600519.SH",), mode="PAPER",
    )
    sell = _accept(runtime, sell_result, "2026-09-16")
    expected_pnls = []
    for index, volume, price in ((1, 1000, "10.00"), (2, 2000, "10.10")):
        order = runtime.read_ledger()["orders"][sell["order_id"]]
        evidence = _bar(policy, order, volume=volume, price=price, index=index, day="2026-09-16")
        clock.value = evidence["available_at"]
        receipt = runtime.confirm(f"feedback-sell-{index}", sell["order_id"], evidence)
        assert receipt["state"] == ("PARTIALLY_FILLED" if index == 1 else "FILLED")
        fill = receipt["result"]
        pnl = Decimal(fill["gross"]) - Decimal(fill["fees"]) - Decimal(fill["cost_basis"])
        assert fill["realized_pnl"] == receipt["fill_progress"]["fills"][-1]["realized_pnl"] == str(pnl)
        expected_pnls.append(str(pnl))
    # 300 shares cost 3005.03 including buy fees. FIFO allocates 1001.68
    # and 2003.35 to sales of 1000.00 and 2020.00, respectively.
    assert expected_pnls == ["-7.19", "15.61"]
    fills = receipt["fill_progress"]["fills"]
    assert sum(Decimal(row["fees"]) for row in fills) == Decimal(fill["cumulative_fees"]) == Decimal("6.55")
    assert {name: sum(Decimal(row["fee_lines"][name]) for row in fills)
            for name in fill["cumulative_fee_lines"]} == {
        name: Decimal(amount) for name, amount in fill["cumulative_fee_lines"].items()
    }
    assert Decimal(runtime.read_ledger()["realized_pnl"]) == sum(map(Decimal, expected_pnls))
    sell_lesson = runtime._knowledge_store.recall(["CN.SH.600519"])[0]
    outcomes = sell_lesson["outcomes"]
    assert sell_lesson["action"] == "EXIT"
    assert [row["realized_pnl"] for row in outcomes] == expected_pnls
    assert [row["detail"]["realized_pnl"] for row in outcomes] == expected_pnls
    assert all(row["detail"]["order_id"] == sell["order_id"] for row in outcomes)
    graph = runtime._knowledge_store.causal_graph("feedback-account")
    edges = [edge for edge in graph["edges"] if edge["decision_ref"] == sell_lesson["lesson_id"]]
    assert {(edge["outcome_ref"], edge["evidence_ref"], edge["relation"]) for edge in edges} == {
        (row["outcome_id"], row["detail"]["receipt_digest"], "caused") for row in outcomes
    }
    reopened = _feedback_reopen(runtime, clock, policy, client, cold=True)
    assert reopened.status()["research_feedback"]["status"] == "CURRENT"
    assert list(reopened._knowledge_store.outcomes_for(sell_lesson["lesson_id"])) == outcomes
    assert reopened._knowledge_store.causal_graph("feedback-account") == graph
    assert reopened._knowledge_store.outcomes_for(lesson["lesson_id"]) == original_buy_outcomes


@pytest.mark.parametrize("corruption", ["cost_basis", "realized_pnl", "legacy"])
def test_paper_default_full_sell_receipt_retains_fifo_cost_and_fill_pnl(tmp_path, corruption):
    from test_close_available import _Clock, _policy, CALENDAR as days, SYMBOL
    from test_paper_risk_recovery_b import fill
    from aq_next.persistence.ledger import canonical

    clock, policy = _Clock(), _policy()
    lease = _lease_support.for_path(tmp_path / "paper.sqlite3")
    store = PaperLedgerStore(tmp_path / "paper.sqlite3", profile_lease=lease,
                             policies={policy.policy_id: policy}, calendars={"calendar@close/1": days}, clock=clock)
    store.initialize("controlled-full-receipt", "100000.00", origin="PAPER_DEFAULT")
    store.control("resume", 0, "resume")
    coordinator = PaperCoordinator(store, tmp_path / "jobs.sqlite3", profile_lease=lease)
    fill(coordinator, store, clock, policy, "buy", "BUY", "2026-09-22")
    buy = store.command_receipt("fill:buy")["result"]["result"]
    clock.value = "2026-09-23T09:40:00+08:00"
    cancelled = coordinator.submit_manual_order(
        command_key="unused-sell", instrument_id=SYMBOL, side="SELL", quantity=100,
        limit_price="9.05", target_date="2026-09-23", policy_id=policy.policy_id, calendar_id="calendar@close/1",
    )
    assert coordinator.cancel_order("cancel-unused", cancelled["order_id"])["state"] == "CANCELLED"
    fill(coordinator, store, clock, policy, "sell", "SELL", "2026-09-23")
    sell = store.command_receipt("fill:sell")["result"]["result"]
    assert "realized_pnl" not in buy
    assert Decimal(sell["cost_basis"]) == Decimal(buy["gross"]) + Decimal(buy["fees"])
    assert Decimal(sell["realized_pnl"]) == Decimal(sell["gross"]) - Decimal(sell["fees"]) - Decimal(sell["cost_basis"])
    def reopen():
        return PaperLedgerStore(store.path, profile_lease=lease, policies=store.policies,
                                calendars=store.calendars, clock=clock)

    assert reopen().snapshot() == store.snapshot()
    sell_id = store.command_receipt("fill:sell")["result"]["order_id"]

    def alter(result):
        if corruption == "legacy":
            result.pop("cost_basis")
            result.pop("realized_pnl")
        else:
            result[corruption] = str(Decimal(result[corruption]) + Decimal("0.01"))

    # Keep the stored state, command and audit hashes coherent. A rejection
    # must come from the independent FIFO replay, not a broken byte hash.
    with sqlite3.connect(store.path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        alter(state["orders"][sell_id]["result"])
        body = canonical(state)
        db.execute("UPDATE state SET body=? WHERE id=1", (body,))
        state_hash = hashlib.sha256(body.encode()).hexdigest()
        previous = "0" * 64
        events = db.execute("SELECT seq, body FROM audit ORDER BY seq").fetchall()
        for seq, raw in events:
            event = json.loads(raw)
            command = event["details"].get("command")
            if command and command["key"] == "fill:sell":
                receipt = json.loads(command["result"])
                alter(receipt["result"])
                command["result"] = canonical(receipt)
                db.execute("UPDATE commands SET result=? WHERE key=?", (command["result"], command["key"]))
            if seq == events[-1][0]:
                event["state_hash"] = state_hash
            raw = canonical(event)
            digest = hashlib.sha256((previous + raw).encode()).hexdigest()
            db.execute("UPDATE audit SET previous=?,body=?,digest=? WHERE seq=?", (previous, raw, digest, seq))
            previous = digest
    if corruption == "legacy":
        assert "cost_basis" not in reopen().snapshot()["orders"][sell_id]["result"]
    else:
        with pytest.raises(LedgerError, match="^PAPER_LOT_HISTORY_INVALID$"):
            reopen().snapshot()


def test_feedback_no_event_with_incomplete_window_leaves_graph_empty(tmp_path):
    runtime, snapshot, clock, _, _ = _feedback_runtime(tmp_path)
    _, accepted, lesson = _feedback_buy(runtime, snapshot)
    order = runtime.read_ledger()["orders"][accepted["order_id"]]
    evidence = _feedback_event(runtime, clock, accepted["order_id"], "2026-09-15")
    evidence.update(kind="NO_EVENT", order_id=accepted["order_id"], coverage_start=order["accepted_at"],
                    coverage_end=order["accepted_at"], available_at=order["freeze_at"])
    clock.value = order["freeze_at"]
    with pytest.raises(LedgerError, match="NO_EVENT_COVERAGE_INVALID"):
        runtime.confirm("unproven-window", accepted["order_id"], evidence)
    assert runtime.status()["research_feedback"]["status"] == "CURRENT"
    assert not runtime._knowledge_store.outcomes_for(lesson["lesson_id"])
    assert runtime._knowledge_store.causal_graph("feedback-account")["edges"] == []
    evidence["coverage_end"] = order["freeze_at"]
    receipt = runtime.confirm("declared-closed-window", accepted["order_id"], evidence)
    assert receipt["state"] == "NO_EVENT" and runtime.read_ledger()["lots"] == []
    assert runtime._knowledge_store.causal_graph("feedback-account")["edges"] == []
