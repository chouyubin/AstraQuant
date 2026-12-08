"""Focused replay admission checks, with no configured service or credential use.

The limited record uses the original Factory/Router/TeamRecordStore and controlled
model transport. App tests control Data issuance, Runtime and Scheduler boundaries;
they do not establish imported-data, full Runtime, or five-role qualification.
"""
from dataclasses import replace
from datetime import datetime
import json
from threading import Event, RLock
from types import SimpleNamespace

import pytest

import test_paper_application as app_fixtures
import test_replay_team_resources as resource_fixtures
import test_research_team_v2_five_roles as team_fixtures
import test_team_role_router as router_fixtures
from aq_next.backtest_replay import REPLAY_BACKTEST_CLOCK, ReplayBacktestClock
from aq_next.data.equity_disclosures import REQUIRED_LOCAL_USES, build_runtime_news_resolution_entry
from aq_next.data.snapshots import Snapshot, SnapshotSource, SourceOrigin
from aq_next.data.trading_calendar import GRADE_SYNTHETIC_TEST, build_calendar
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import (
    PaperApplication, PaperApplicationError, _AutomaticPermitGate, _ScheduledResearchRunner,
)
from aq_next.paper_scheduler import BoundedClock, ScheduledPaperResearch
from aq_next.research.replay_team import bind_replay_team_resources
from aq_next.research.team_factory import PaperTeamRunnerFactory
from aq_next.runtime import ApplicationRuntime, _require_complete_team_analysis


NOW = datetime.fromisoformat(team_fixtures.NOW)
FILL_ONLY = {"status": "NOT_READY", "reasons": ["PAPER_FILL_NOT_READY"]}


def _spec(**changes):
    base = app_fixtures._spec()
    return replace(base, **{
        "policy": paper_default_policy_from_config(
            policy_id="controlled-replay-limited", known_at="2026-09-14T00:00:00+08:00",
            instruments=(team_fixtures.INSTRUMENT,),
        ),
        "schedule": replace(base.schedule, trading_days=("2026-09-14", "2026-09-15"),
                            run_times=("18:01:00",)),
        "calendar_days": ("2026-09-14", "2026-09-15"), "symbols": ("600000.SH",),
        "real_data_ready": True, "trusted_clock_ready": True, "model_ready": True,
        "paper_fill_ready": False, "clock_binding_id": REPLAY_BACKTEST_CLOCK,
        **changes,
    })


def _task(spec):
    return ScheduledPaperResearch(
        task_key="task-v2", schedule_id=spec.schedule.schedule_id,
        manifest_version=spec.schedule.version, manifest_digest="d" * 64,
        calendar_id=spec.calendar_id, scheduled_for=team_fixtures.NOW,
        clock_lower=team_fixtures.NOW, clock_upper=team_fixtures.NOW,
        clock_origin=REPLAY_BACKTEST_CLOCK,
    )


def _snapshot(profile):
    evidence = team_fixtures._evidence(with_news=False)
    cutoff = datetime.fromisoformat(evidence["knowledge_cutoff"])
    return Snapshot(
        schema="AQN-MARKET-SNAPSHOT/0.1", snapshot_id=evidence["snapshot_ref"],
        revision_id="controlled", supersedes=None, snapshot_at=cutoff, timezone="Asia/Shanghai",
        knowledge_cutoff=cutoff,
        source=SnapshotSource("CONTROLLED-HISTORICAL-BARS", SourceOrigin.SYNTHETIC, None, None, None),
        content_hash=evidence["snapshot_hash"], stored_path=profile / "controlled-snapshot.json",
        instruments=(), calendar=(), raw_prices=(), research_prices=(), financials=(),
        event_responses=(), issues=(),
    )


def _runner(profile, *, spec=None):
    spec = spec or _spec()
    calls = []
    snapshot = _snapshot(profile)

    def forbidden(name):
        def call(*args, **kwargs):
            calls.append(name)
            raise AssertionError(f"unexpected {name}")
        return call

    runtime = SimpleNamespace(
        _verify_issued_snapshot=lambda value: calls.append(("verify", value)),
        research_snapshot=forbidden("research"), read_ledger=forbidden("read_ledger"),
        _bind_automatic_permit_result=forbidden("bind"), accept_intent=forbidden("accept"),
    )
    runner = _ScheduledResearchRunner(runtime, spec, lambda: NOW, lambda task: snapshot)
    # Snapshot issuance and holdings selection belong to Runtime, outside these admission tests.
    runner._research_scope = lambda snap, actual_spec, task: (("600000.SH",), {"scope_status": "READY"})
    return runner, runtime, calls, snapshot


def test_fill_bypass_requires_exact_true_and_preserves_readiness_qualification_and_gate(tmp_path):
    runner, runtime, calls, snapshot = _runner(tmp_path)
    task = _task(runner._spec)
    for check in (None, lambda: False, lambda: 1):
        runner._replay_limited_analysis_check = check
        with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
            runner(task)
    assert calls == []
    runner._replay_limited_analysis_check = lambda: True
    original_spec = runner._spec
    for field in ("real_data_ready", "trusted_clock_ready"):
        runner._spec = replace(original_spec, **{field: False})
        with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
            runner(task)
    runner._spec = original_spec

    def qualification_failed():
        raise PaperApplicationError("CONTROLLED_MODEL_QUALIFICATION_NOT_READY")

    runner._runtime_qualification_check = qualification_failed
    with pytest.raises(PaperApplicationError, match="CONTROLLED_MODEL_QUALIFICATION_NOT_READY"):
        runner(task)
    runner._runtime_qualification_check = None
    runner._intervention_gate = _AutomaticPermitGate()
    with pytest.raises(Exception) as denied:
        runner(task)
    assert denied.value.code == "AUTO_RESEARCH_SUPERSEDED"
    runner._intervention_gate = None
    runner._team_recovery_context.current = {"subject_id": "recovery", "attempt_id": "attempt"}
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        runner(task)
    runner._team_recovery_context.current = None
    assert calls == []

    answers = iter((True, False))
    runner._replay_limited_analysis_check = lambda: next(answers)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        runner(task)
    assert calls == [("verify", snapshot)]


def _limited_team_result(profile_root, isolated_profile_lease_factory, monkeypatch):
    args, budget, clients, openers, closed = resource_fixtures._resources(
        profile_root, isolated_profile_lease_factory,
    )
    resources = bind_replay_team_resources(**args)
    snapshot = _snapshot(args["profile_dir"])
    evidence = team_fixtures._evidence(with_news=False)
    evidence["entries"] = [row for row in evidence["entries"] if row["kind"] != "FINANCIAL"]
    resolution = resources.team_runner_factory.resolve_disclosure_resolutions(
        snapshot, (team_fixtures.INSTRUMENT,), required_uses=REQUIRED_LOCAL_USES,
    )[team_fixtures.INSTRUMENT]
    assert resolution.status == "SOURCE_NOT_CONFIGURED" and resolution.coverage is None
    evidence["entries"].append(build_runtime_news_resolution_entry(evidence["snapshot_hash"], resolution))
    task = team_fixtures._task(evidence)
    for opener in openers.values():
        opener.task = task
    original_response = router_fixtures._team_response

    def limited_response(role_id, messages, role_task):
        response = json.loads(original_response(role_id, messages, role_task))
        binding = json.loads(messages[1]["content"].split("\n", 1)[0])
        if "analysis_scope" in binding:
            response["direction"] = "ABSTAIN"
        return json.dumps(response)

    monkeypatch.setattr(router_fixtures, "_team_response", limited_response)
    context = resources.team_runner_factory.prepare(
        task, evidence, task.evidence_refs,
        trusted_runtime_identity={
            "account_id": args["configuration"]["account_id"],
            "profile_id": "controlled-replay-profile",
            "account_profile_binding_id": "controlled-replay-account-binding",
        },
        model_grant_identity=args["budget_client"].usage_grant_identity,
    )
    result = context.runner.run(
        task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
        now=context.binding_reading.upper.isoformat(),
        completion_clock=lambda: context.clock_reading().upper.isoformat(),
        local_projection=ApplicationRuntime._team_v2_reference_projection, team_binding=context.binding,
    )
    assert result.intents == () and result.synthesis_receipt is None
    assert {role: len(opener.calls) for role, opener in openers.items()} == {
        "market_analyst": 1, "fundamental_analyst": 0, "news_announcement_analyst": 1,
        "counter_reviewer": 1, "synthesizer": 0,
    }
    return resources.team_record_store, result, task, snapshot


def test_original_runner_returns_saved_limited_record_with_no_acceptance(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    records, team_result, team_task, snapshot = _limited_team_result(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    runner, runtime, calls, _ = _runner(tmp_path)
    runner._snapshot_resolver = lambda task: snapshot
    runner._replay_limited_analysis_check = lambda: True
    runner._intervention_gate = gate = _AutomaticPermitGate()
    runtime._team_record_store = records

    def limited_research(actual_snapshot, **kwargs):
        assert actual_snapshot is snapshot and kwargs["task_id"] == team_task.task_id
        calls.append("research")
        _require_complete_team_analysis(team_result, team_task)

    runtime.research_snapshot = limited_research
    with gate.automatic_run():
        result = runner(_task(runner._spec))
    assert result["status"] == "LIMITED_ANALYSIS"
    assert result["limited_run_id"] == team_result.run_record.run_id
    assert result["orders_created"] == 0 and result["acceptable_for_paper"] is False
    assert result["research_scope"]["completed_instruments"] == []
    assert result["research_scope"]["unavailable"]
    assert calls == [("verify", snapshot), "research"]
    saved = records.get_run(result["limited_run_id"])
    assert saved["status"] == "LIMITED_ANALYSIS" and saved["result_id"] is None
    assert saved["intent_actions"] == []


def test_normal_research_return_cannot_reach_result_binding_or_intent_acceptance(tmp_path):
    runner, runtime, calls, snapshot = _runner(tmp_path)
    runner._replay_limited_analysis_check = lambda: True
    runner._intervention_gate = gate = _AutomaticPermitGate()
    runner._risk_policy_activation_handler = lambda task: pytest.fail("limited round applied risk change")

    class ForbiddenResult:
        def __getattribute__(self, name):
            raise AssertionError(f"limited round touched normal result: {name}")

    runtime.research_snapshot = lambda *args, **kwargs: ForbiddenResult()
    with gate.automatic_run(), pytest.raises(PaperApplicationError, match="PAPER_REPLAY_FILL_NOT_READY"):
        runner(_task(runner._spec))
    assert calls == [("verify", snapshot)]


def _app_owner_fixture(tmp_path, isolated_profile_lease_factory, monkeypatch):
    args, budget, clients, openers, closed = resource_fixtures._resources(
        tmp_path, isolated_profile_lease_factory,
    )
    configuration = {**args["configuration"], "minute_bar_source_provider_contract_ids": []}
    clock = ReplayBacktestClock(
        start=NOW,
        calendar=build_calendar(
            days=["2026-09-14", "2026-09-15"], market="CN-SH-SZ", calendar_id="controlled-replay@1",
            source="controlled-test", source_grade=GRADE_SYNTHETIC_TEST,
            acquired_at="2026-09-14T00:00:00+08:00",
        ),
        session_windows=(("18:00:00", "19:00:00", "19:00:00"),), time_source=lambda: 1.0,
    )
    old_factory = args["team_runner_factory"]
    args.update(configuration=configuration, replay_clock=clock, team_runner_factory=PaperTeamRunnerFactory(
        profile_dir=args["profile_dir"], configuration=configuration, record_store=args["team_record_store"],
        route_clients=clients, capacity_registry=old_factory._capacity_registry,
        clock=clock, clock_ready=lambda: True,
    ))
    resources = bind_replay_team_resources(**args)
    spec = _spec(**{key: configuration[key] for key in (
        "account_id", "model_account_id", "model_grant_id", "model_grant_version",
    )})
    runtime = SimpleNamespace(
        _ledger=SimpleNamespace(clock=clock, snapshot=lambda: {"new_enabled": True},
                                command_receipt=lambda key: {"status": "NOT_FOUND"}),
        _team_runner_factory=resources.team_runner_factory, _team_record_store=resources.team_record_store,
    )

    class ControlledMarket:
        def snapshot(self, task):
            raise AssertionError("App eligibility does not fetch market data")

    market = ControlledMarket()
    market._clock, market._runtime = clock, runtime
    runner = _ScheduledResearchRunner(runtime, spec, lambda: NOW, market.snapshot, market)
    app = PaperApplication.__new__(PaperApplication)
    app._closed = app._closing = False
    app._spec, app._runtime = spec, runtime
    app._profile_dir, app._profile_lease = args["profile_dir"], args["profile_lease"]
    app._research_team_runner_factory = resources.team_runner_factory
    app._event_resolver, app._account_configuration_digest = market, configuration["digest"]
    app._runtime_qualification_resources = None
    app._scheduler = SimpleNamespace(
        _runner=runner, _lock=RLock(), _profile_lock=RLock(),
        preset_activation_snapshot=lambda: {"active_reference": None, "pending_reference": None},
        team_recovery_status=lambda: {"subject": None}, status=lambda: {"last_task_key": None},
    )
    app._risk_components = {"policy_store": RiskPolicyStore(
        args["profile_dir"] / "controlled-risk-policy.sqlite3", profile_lease=args["profile_lease"],
    )}
    app.status = lambda: dict(FILL_ONLY)
    source_calls = []

    def controlled_data_issuance(actual_market, *, profile_dir, profile_lease):
        source_calls.append((actual_market, profile_dir, profile_lease))
        assert actual_market is market and profile_dir == app._profile_dir and profile_lease is args["profile_lease"]
        return ()

    # Data's real owner-issued import proof has its own integration tests.
    monkeypatch.setattr("aq_next.backtest_runner.replay_team_source_contract_ids", controlled_data_issuance)
    app._lock, app._research_dispatch_idle = RLock(), Event()
    app._active_research_dispatches = 0
    app._activity = SimpleNamespace(begin=lambda name: "activity", phase=lambda *args: None, finish=lambda *args, **kw: None)
    app._prepare_host_recovery = lambda: {"validated": True}
    app._run_limited_analysis_if_due = lambda *args: None
    app._intervention_gate = _AutomaticPermitGate()
    # This fixture has no PaperSession: retain the original Lease boundary explicitly.
    app._profile_operation = args["profile_lease"].operation
    return app, source_calls


def test_app_admission_requires_same_replay_owners_and_sole_fill_gap_before_original_tick_gate(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    app, source_calls = _app_owner_fixture(tmp_path, isolated_profile_lease_factory, monkeypatch)
    assert not app._runtime._team_record_store.path.exists()
    assert app._replay_limited_analysis_allowed() is True
    assert not app._runtime._team_record_store.path.exists()
    assert source_calls[-1] == (app._event_resolver, app._profile_dir, app._profile_lease)
    for state in (
        {"status": "READY", "reasons": []}, {"status": "NOT_READY", "reasons": []},
        {"status": "NOT_READY", "reasons": ["PAPER_FILL_NOT_READY", "MODEL_NOT_READY"]},
    ):
        assert app._replay_limited_analysis_allowed(state) is False
    runner, factory, market = app._scheduler._runner, app._research_team_runner_factory, app._event_resolver
    for owner, field, replacement in (
        (app, "_spec", replace(app._spec, model_ready=False)),
        (app, "_runtime_qualification_resources", object()),
        (app, "_account_configuration_digest", "f" * 64),
        (app._runtime, "_team_runner_factory", object()),
        (app._runtime, "_team_record_store", object()),
        (app._runtime._ledger, "clock", lambda: NOW),
        (runner, "_event_resolver", object()), (runner, "_snapshot_resolver", lambda task: None),
        (market, "_runtime", object()), (market, "_clock", object()),
        (factory, "_configuration_json", json.dumps({**json.loads(factory._configuration_json), "account_id": "other"})),
        (factory.disclosure_registry, "_contracts", {"current-source": object()}),
        (app._scheduler, "preset_activation_snapshot", lambda: {"active_reference": "preset", "pending_reference": None}),
        (app._scheduler, "preset_activation_snapshot", lambda: {"active_reference": None, "pending_reference": "preset"}),
        (app._scheduler, "team_recovery_status", lambda: {"subject": {"subject_id": "recovery"}}),
        (app._risk_components["policy_store"], "activation_status", lambda account: {"pending": {"approval_id": "pending"}}),
    ):
        with monkeypatch.context() as scoped:
            scoped.setattr(owner, field, replacement)
            assert app._replay_limited_analysis_allowed(FILL_ONLY) is False, field
    with monkeypatch.context() as scoped:
        scoped.setattr("aq_next.backtest_runner.replay_team_source_contract_ids", lambda *args, **kw: ("minute-source",))
        assert app._replay_limited_analysis_allowed(FILL_ONLY) is False

    ticks = []

    def scheduler_tick(clock):
        app._intervention_gate.assert_permit(app._intervention_gate.current_permit())
        ticks.append(clock)
        return {"status": "CONTROLLED_SCHEDULER_BOUNDARY", "task_key": "task-v2"}

    app._scheduler.tick = scheduler_tick
    bounded = BoundedClock(NOW, NOW, REPLAY_BACKTEST_CLOCK, True)
    app.status = lambda: {"status": "NOT_READY", "reasons": ["MODEL_NOT_READY", "PAPER_FILL_NOT_READY"]}
    assert app.tick(bounded)["status"] == "NOT_READY" and ticks == []
    app.status = lambda: dict(FILL_ONLY)
    assert app.tick(bounded)["status"] == "CONTROLLED_SCHEDULER_BOUNDARY" and ticks == [bounded]
    assert app._active_research_dispatches == 0 and app._research_dispatch_idle.is_set()
    assert app._intervention_gate.current_permit() is None


def test_resume_rechecks_replay_owner_at_both_existing_commit_guard_boundaries(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    app, source_calls = _app_owner_fixture(tmp_path, isolated_profile_lease_factory, monkeypatch)
    runtime, scheduler, market = app._runtime, app._scheduler, app._event_resolver
    original_clock = market._clock
    app.intervention_scope = app._intervention_scope
    runtime.assert_restore_marker_absent = lambda: None
    runtime._assert_emergency_stop_clear = lambda: None
    runtime.read_ledger = lambda: {"new_enabled": True}
    scheduler.control_receipt = lambda *args: None
    app._scheduler_wake = Event()
    commits, fences = [], []
    replace_at = ["runtime"]

    def resume(key, *, resume_mutation_guard):
        assert scheduler._lock._is_owned() and scheduler._profile_lock._is_owned()
        fences.append("runtime")
        if replace_at[0] == "runtime":
            market._clock = object()
        resume_mutation_guard()
        commits.append("runtime")
        return {"status": "CONTROLLED_COMMITTED"}

    def activate(key, action, *, not_before, activation_guard):
        assert action == "ACTIVATE"
        assert scheduler._lock._is_owned() and scheduler._profile_lock._is_owned()
        fences.append("scheduler")
        if replace_at[0] == "scheduler":
            market._clock = object()
        activation_guard()
        commits.append("scheduler")
        return {"status": "CONTROLLED_COMMITTED"}

    # These stubs invoke the original control method's supplied guards at the
    # owner commit boundary; they do not simulate a real Ledger transaction.
    runtime.resume, scheduler.control = resume, activate
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        app.control("controlled-resume-1", "RESUME")
    assert fences == ["runtime"] and commits == []
    market._clock = original_clock
    replace_at[0] = "scheduler"
    fences.clear()
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        app.control("controlled-resume-2", "RESUME")
    assert fences == ["runtime", "scheduler"] and commits == ["runtime"]
    assert not app._scheduler_wake.is_set()
