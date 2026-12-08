"""CONTROLLED replay assembly and original five-role record projections.

Only temporary settings and synthetic credentials are used. Daily-only replay
has no qualified financial/news input; it must not become complete research.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import _lease_support
import aq_next.backtest_runner as runner_module
import aq_next.paper_application as application_module
from aq_next.backtest_replay import project_backtest_research_round
from aq_next.backtest_runner import BacktestRequestError, BacktestRunner, render_markdown_report
from aq_next.contracts import digest
from aq_next.providers.budgeted import BudgetKind, BudgetStore, BudgetedModelClient
from aq_next.research.replay_team import bind_replay_team_resources, replay_team_configuration_fields
from aq_next.research.team_binding import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
from aq_next.research.team_factory import PaperTeamRunnerFactory
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry
from test_backtest_runner import (
    RANGE_END, RANGE_START, SYMBOL, TODAY, make_runner, patched_replay_transport, synthetic_calendar,
)
from test_paper_account_config_v4 import _controlled_model_binding
import test_paper_team_runtime_v2 as team_runtime_fixture


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    _lease_support.open_for(tmp_path)
    try:
        yield
    finally:
        _lease_support.clear()


@pytest.fixture
def replay_team_case(tmp_path, monkeypatch):
    root = tmp_path / "data"
    lease = _lease_support.at(root)
    route, capability = _controlled_model_binding(root, profile_lease=lease)
    # Public test capacity describes this controlled route only, never a
    # product capacity qualification or source/model-input permission.
    route["capacity"]["capacity_basis"]["observed_at"] = "2026-08-01T00:00:00+08:00"
    source_configuration = {
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "team_role_routes": [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ],
        "model_name": route["requested_model_id"], "model_provider_id": route["provider_id"],
    }
    case = SimpleNamespace(
        root=root, lease=lease, capability=capability, route=route,
        source_configuration=source_configuration,
        configuration_calls=[], resource_calls=[], opens=[], app_ticks=[], assembly_errors=[],
        wire_calls=[], saved_settings=(root / "settings.json").read_bytes(),
        configuration_hook=None, configuration_transform=lambda value: value,
    )
    case.transport = patched_replay_transport(monkeypatch)

    def no_model_wire(*args, **kwargs):
        case.wire_calls.append((args, kwargs))
        pytest.fail("daily-only replay reached model dispatch without required source evidence")

    monkeypatch.setattr(BudgetedModelClient, "_execute_prepared", no_model_wire)

    def configuration_factory(**context):
        assert set(context) == {
            "profile_dir", "profile_lease", "backtest_id", "account_id", "replay_clock",
            "snapshot_store", "market_data", "strategy_config", "base_configuration",
        }
        assert context["profile_lease"] is not lease
        assert context["profile_lease"].profile_root == context["profile_dir"].resolve()
        assert context["snapshot_store"]._profile_lease is context["profile_lease"]
        sources = runner_module.replay_team_source_contract_ids(
            context["market_data"], profile_dir=context["profile_dir"],
            profile_lease=context["profile_lease"],
        )
        assert sources == ()
        case.configuration_calls.append(context)
        if case.configuration_hook is not None:
            case.configuration_hook(context)
        fields = replay_team_configuration_fields(
            account_id=context["account_id"], source_configuration=source_configuration,
            minute_bar_source_provider_contract_ids=sources,
        )
        return case.configuration_transform(fields)

    def resources_factory(**context):
        assert set(context) == {
            "profile_dir", "profile_lease", "backtest_id", "account_id", "replay_clock",
            "snapshot_store", "market_data", "strategy_config", "configuration",
        }
        configuration = context["configuration"]
        profile, child = context["profile_dir"], context["profile_lease"]
        assert configuration == json.loads((profile / "paper-account-config.json").read_bytes())
        assert configuration["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/4"
        assert configuration["account_id"] == configuration["model_account_id"] == context["account_id"]
        grant_id = "paper-model-grant-" + hashlib.sha256(context["account_id"].encode()).hexdigest()[:24]
        assert configuration["model_grant_id"] == grant_id
        from aq_next.paper_runtime_resources import build_replay_team_model_resources

        resources = build_replay_team_model_resources(
            profile, configuration, profile_lease=child, model_source_profile=root,
            model_source_lease=lease, replay_clock=context["replay_clock"],
            backtest_id=context["backtest_id"],
        )
        client = resources.budget_client
        assert client.usage_grant_identity == (grant_id, 1, context["account_id"], BudgetKind.MODEL)
        assert client.budget_store._profile_lease is child
        case.resource_calls.append((context, resources))
        return resources

    original_open = application_module.open_assembled_paper_application

    def open_spy(**kwargs):
        context, resources = case.resource_calls[-1]
        assert kwargs["team_runner_factory"] is resources.team_runner_factory
        assert kwargs["team_record_store"] is resources.team_record_store
        assert kwargs["budget_client"] is resources.budget_client
        assert kwargs["profile_lease"] is context["profile_lease"]
        assert kwargs["snapshot_store"] is context["snapshot_store"]
        assert kwargs["ledger_clock"] is context["replay_clock"]
        assert kwargs["event_resolver"] is context["market_data"]
        assert kwargs["valuation_resolver"] == context["market_data"].valuation_marks
        assert kwargs["team_record_store"]._profile_lease is kwargs["profile_lease"]
        assert kwargs["team_record_store"].path == context["profile_dir"] / "research-team-records.sqlite3"
        application = original_open(**kwargs)
        assert application._runtime._decision_schema_version == 2
        assert application._runtime._team_record_store is resources.team_record_store
        case.opens.append(application)
        return application

    monkeypatch.setattr(application_module, "open_assembled_paper_application", open_spy)
    original_tick = application_module.PaperApplication.tick

    def tick_spy(application, clock):
        outcome = original_tick(application, clock)
        case.app_ticks.append(json.loads(json.dumps(dict(outcome))))
        return outcome

    monkeypatch.setattr(application_module.PaperApplication, "tick", tick_spy)
    original_assembly = runner_module._assemble_backtest_application

    def assembly_spy(**kwargs):
        try:
            return original_assembly(**kwargs)
        except Exception as exc:
            case.assembly_errors.append(str(exc))
            raise

    runner = BacktestRunner(
        data_root=root, profile_lease=lease, today_provider=lambda: TODAY,
        calendar_factory=synthetic_calendar, assembly_builder=assembly_spy,
        research_team_configuration_factory=configuration_factory,
        research_team_resources_factory=resources_factory,
        model_source_profile=root, model_source_lease=lease,
        budget_client_factory=lambda *_args, **_kwargs: pytest.fail("team replay fell back to the legacy client"),
    )
    case.runner = runner
    case.configuration_factory, case.resources_factory = configuration_factory, resources_factory

    def submit_and_run():
        submitted = runner.submit(
            symbols=[SYMBOL], start_date=RANGE_START, end_date=RANGE_END,
            initial_cash="10000.00", clock_speed=600,
        )
        return submitted, runner.run(submitted["backtest_id"])

    case.run = submit_and_run
    return case


def test_original_runner_assembles_child_team_and_reports_real_daily_input_gaps(replay_team_case):
    case = replay_team_case
    submitted, result = case.run()
    assert result["status"] == "COMPLETED", result
    assert case.assembly_errors == []
    assert len(case.configuration_calls) == len(case.resource_calls) == len(case.opens) == 1
    assert len(case.app_ticks) == 5
    assert case.wire_calls == []
    report = case.runner.report(submitted["backtest_id"])
    execution = report["coverage"]["research_execution"]
    assert execution["mode"] == "FIVE_ROLE_TEAM"
    assert execution["readiness"] == case.resource_calls[0][1].research_team_readiness
    assert len(execution["rounds"]) == len(case.app_ticks)
    assert execution["completed_team_rounds"] == execution["model_roles_completed"] == 0
    assert all(row["five_role_execution_completed"] is False for row in execution["rounds"])
    assert all(row["status"] != "SUCCEEDED" for row in execution["rounds"])
    # This fixture has no dispatch-qualified capacity. The original program
    # evidence and preflight refusal must remain visible even when the team
    # cannot complete limited analysis; generic runner errors are insufficient.
    blocked_rounds = execution["rounds"]
    assert all(row["run_status"] == "BLOCKED"
               and row["error"] == "TEAM_ROLE_CAPACITY_UNAVAILABLE"
               and row["record_status"] == "RECORDED" and row["team_run_id"]
               for row in blocked_rounds), blocked_rounds
    assert all(row["request_count"] == 1 and row["attempt_count"] == 0
               and [role["role_id"] for role in row["roles"]] == ["evidence_service"]
               and row["roles"][0]["status"] == "LIMITED_ANALYSIS"
               for row in blocked_rounds)
    assert all(any("POSITION_STATE unavailable" in limitation
                   for limitation in row["limitations"])
               for row in blocked_rounds)
    profile = Path(submitted["profile_path"])
    with case.lease.operation(), case.lease.child_profile_operation(profile) as child:
        cold = TeamRecordStore(profile, profile_lease=child)
        for row in execution["rounds"]:
            if row["team_run_id"] is not None:
                stored = cold.get_run(row["team_run_id"])
                assert stored is not None and stored["status"] == row["run_status"]
                assert stored["status"] != "COMPLETED"
                requests = cold.list_requests(row["team_run_id"])
                assert len(requests) == 1
                assert requests[0]["request"]["status"] == "PREFLIGHT_FAILED"
                assert requests[0]["attempts"] == () and requests[0]["result"] is None
    assert report["orders"] == report["fills"] == []
    assert (case.root / "settings.json").read_bytes() == case.saved_settings
    assert not (case.root / "paper.sqlite3").exists()
    assert not (case.root / "research-team-records.sqlite3").exists()
    restarted = make_runner(case.root.parent, data_root=case.root, profile_lease=case.lease)
    assert restarted.report(submitted["backtest_id"]) == report
    markdown = (profile / "reports" / ("report-" + submitted["backtest_id"] + ".md")).read_text("utf-8")
    assert "原五角色团队" in markdown


def test_replay_team_source_context_and_exact_configuration_cannot_be_forged(replay_team_case):
    case = replay_team_case
    checked = []

    def verify_context(context):
        market = context["market_data"]
        foreign = case.root.parent / "other-profile"
        foreign_lease = _lease_support.at(foreign)
        with pytest.raises(BacktestRequestError, match="BACKTEST_TEAM_REPLAY_SOURCE_BINDING_INVALID"):
            runner_module.replay_team_source_contract_ids(
                market, profile_dir=foreign, profile_lease=foreign_lease,
            )
        forged = object.__new__(type(market))
        forged.__dict__.update(market.__dict__)
        with pytest.raises(BacktestRequestError, match="BACKTEST_TEAM_REPLAY_SOURCE_BINDING_INVALID"):
            runner_module.replay_team_source_contract_ids(
                forged, profile_dir=context["profile_dir"], profile_lease=context["profile_lease"],
            )
        original = market.provider
        replacement = object.__new__(type(original))
        replacement.__dict__.update(original.__dict__)
        market.provider = replacement
        try:
            with pytest.raises(BacktestRequestError, match="BACKTEST_TEAM_REPLAY_SOURCE_BINDING_INVALID"):
                runner_module.replay_team_source_contract_ids(
                    market, profile_dir=context["profile_dir"], profile_lease=context["profile_lease"],
                )
        finally:
            market.provider = original
        assert runner_module.replay_team_source_contract_ids(
            market, profile_dir=context["profile_dir"], profile_lease=context["profile_lease"],
        ) == ()
        checked.append(True)

    case.configuration_hook = verify_context
    case.configuration_transform = lambda fields: {**fields, "strategy_version": "UNAUTHORIZED_REPLACEMENT"}
    submitted, result = case.run()
    assert checked == [True]
    assert result["status"] == "FAILED"
    assert case.assembly_errors == ["BACKTEST_TEAM_CONFIGURATION_INVALID"]
    assert case.resource_calls == case.opens == case.app_ticks == case.wire_calls == []
    assert not (Path(submitted["profile_path"]) / "paper-account-config.json").exists()
    assert (case.root / "settings.json").read_bytes() == case.saved_settings


def test_replay_team_requires_paired_factories_and_complete_role_configuration(replay_team_case):
    case = replay_team_case
    for fields in (
        {"research_team_configuration_factory": case.configuration_factory},
        {"research_team_resources_factory": case.resources_factory},
    ):
        with pytest.raises(BacktestRequestError, match="BACKTEST_TEAM_FACTORIES_REQUIRED"):
            BacktestRunner(data_root=case.root, profile_lease=case.lease, **fields)
    assert case.configuration_calls == case.resource_calls == case.wire_calls == []

    def missing_field(fields):
        fields.pop("team_role_routes")
        return fields

    case.configuration_transform = missing_field
    submitted, result = case.run()
    assert result["status"] == "FAILED"
    assert case.assembly_errors == ["BACKTEST_TEAM_CONFIGURATION_INVALID"]
    assert case.resource_calls == case.opens == case.app_ticks == case.wire_calls == []
    execution = case.runner.report(submitted["backtest_id"])["coverage"]["research_execution"]
    assert execution["mode"] == "FIVE_ROLE_TEAM" and execution["readiness"] == "NOT_READY"
    assert execution["rounds"] == [] and execution["completed_team_rounds"] == 0
    assert execution["model_roles_completed"] == 0 and execution["limitations"]
    assert (case.root / "settings.json").read_bytes() == case.saved_settings


def test_replay_report_counts_original_five_role_records_and_keeps_unknown_actual_cost(tmp_path, monkeypatch):
    # This separate SOURCE-only fixture executes the original runtime and
    # ResearchTeamRunner. Its router is controlled, not a real model service.
    # The older fixture used 14:59, which is now correctly a closing-auction
    # phase. This record-projection check uses the original continuous phase.
    for name, value in {
        "_BINDING_START": "2026-09-15T10:00:01+08:00",
        "_RUNNER_NOW": "2026-09-15T10:00:02+08:00",
        "_ATTEMPT_DONE": "2026-09-15T10:00:10+08:00",
    }.items():
        monkeypatch.setattr(team_runtime_fixture, name, value)
    monkeypatch.setattr(team_runtime_fixture._LedgerClock, "value", "2026-09-15T10:00:00+08:00")
    expires = "2026-09-15T10:20:00+08:00"
    # Bind completion readings to the same continuous session; the shared
    # fixture's default completion clock remains at the closing auction.
    context = team_runtime_fixture._build_runtime(
        tmp_path, "http://127.0.0.1:1/v1",
        completion_readings=tuple(
            team_runtime_fixture.ClockReading(
                datetime.fromisoformat(f"2026-09-15T10:00:{second:02d}+08:00"),
                datetime.fromisoformat(f"2026-09-15T10:00:{second + 1:02d}+08:00"),
                "SOURCE_FIXTURE",
            ) for second in (11, 13, 15, 17, 19)
        ),
    )
    scheduler = team_runtime_fixture.PaperScheduler.create(
        context["profile"], profile_lease=context["lease"],
        manifest=team_runtime_fixture.scheduler_fixtures._manifest(),
        command_key="controlled-team-report-emergency-owner",
        runner=lambda _task: pytest.fail("report fixture does not dispatch through this scheduler"),
        team_reference_resolver=context["runtime"].team_reference_for_result,
    )
    context["runtime"].bind_emergency_control_owner(scheduler)
    snapshot = team_runtime_fixture._prepare_fixture(monkeypatch, context, expires_at=expires)
    try:
        result = team_runtime_fixture._run(context, snapshot, expires_at=expires)
    finally:
        scheduler.close()
    assert context["factory"].router.external_calls == list(MODEL_ROLE_IDS)
    cold = TeamRecordStore(context["profile"], profile_lease=context["lease"])
    outcome = {
        "status": "SUCCEEDED", "task_id": result.task.task_id,
        "team_run_id": result.team_run_id, "team_binding_hash": result.team_binding_hash,
        "result_id": result.result_id,
    }
    reading = datetime.fromisoformat(team_runtime_fixture._ATTEMPT_DONE)
    projected = project_backtest_research_round(
        outcome=outcome, record_store=cold, execution_mode="FIVE_ROLE_TEAM", replay_at=reading,
    )
    assert projected["record_status"] == "RECORDED", projected
    assert projected["run_status"] == "COMPLETED" and projected["five_role_execution_completed"] is True
    assert projected["model_roles_recorded"] == projected["model_roles_completed"] == 5
    assert projected["request_count"] == projected["attempt_count"] == 5
    assert projected["team_binding_hash"] == cold.get_binding(result.team_run_id)["binding_hash"]
    actual_roles = {row["role_id"]: row for row in cold.list_roles(result.team_run_id)}
    assert set(actual_roles) == {"evidence_service", *MODEL_ROLE_IDS}
    for row in projected["roles"]:
        stored = actual_roles[row["role_id"]]
        assert (row["role_kind"], row["status"], row["model_version"]) == (
            stored["role_kind"], stored["status"], stored["model_version"],
        )
        assert row["usage"]["actual_cost_total"] is None
        assert row["usage"]["actual_cost_status"] == "UNKNOWN"
    assert projected["usage"]["actual_cost_total"] is None
    assert projected["usage"]["actual_cost_currency"] is None
    assert projected["usage"]["actual_cost_status"] == "UNKNOWN"
    serialized = json.dumps(projected)
    assert all(key not in serialized for key in ("response_content", "wire_body", "messages", "api_key"))

    report = BacktestRunner.build_report_body({
        "backtest_id": "CONTROLLED_RECORD_PROJECTION", "status": "COMPLETED",
        "coverage": {"research_execution": {
            "mode": "FIVE_ROLE_TEAM", "readiness": "CONTROLLED_SOURCE_FIXTURE",
            "rounds": [projected], "completed_team_rounds": int(projected["five_role_execution_completed"]),
            "model_roles_completed": projected["model_roles_completed"], "limitations": [],
        }},
    })
    assert report["coverage"]["research_execution"]["rounds"][0] == projected
    markdown = render_markdown_report(report)
    assert "原五角色团队" in markdown and result.team_run_id in markdown
    for role in MODEL_ROLE_IDS:
        assert role in markdown

    legacy = project_backtest_research_round(
        outcome={"status": "SUCCEEDED"}, record_store=cold,
        execution_mode="LEGACY_SINGLE_CLIENT", replay_at=reading,
    )
    assert legacy["roles"] == [] and legacy["five_role_execution_completed"] is False
    assert legacy["model_roles_recorded"] == legacy["model_roles_completed"] == 0
    wrong_reference = project_backtest_research_round(
        outcome={**outcome, "task_id": "OTHER_CONTROLLED_TASK"}, record_store=cold,
        execution_mode="FIVE_ROLE_TEAM", replay_at=reading,
    )
    assert wrong_reference["record_status"] == "NOT_READY"
    assert wrong_reference["reason_code"] == "BACKTEST_RESEARCH_RUN_BINDING_MISMATCH"
    assert wrong_reference["roles"] == [] and wrong_reference["five_role_execution_completed"] is False


def test_replay_model_wait_keeps_clock_fixed_and_retains_outcome_before_fill_failure():
    import threading

    from aq_next.backtest_replay import ReplayBacktestClock
    from aq_next.paper_scheduler import BoundedClock

    for fail_pump in (False, True):
        monotonic = [0.0]
        clock = ReplayBacktestClock(
            start=datetime.fromisoformat(RANGE_START + "T09:32:00+08:00"),
            calendar=synthetic_calendar(), clock_speed=600, time_source=lambda: monotonic[0],
        )
        reading = clock()
        tick_clock = BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True)
        initial = clock.replay_now()
        entered, release = threading.Event(), threading.Event()
        pumps, completed = [], []
        outcome = {"status": "LIMITED_ANALYSIS", "task_key": "CONTROLLED-WAIT"}

        class WaitingApplication:
            def tick(self, supplied):
                assert supplied is tick_clock and clock.state == "PAUSED"
                entered.set()
                assert release.wait(2), "original fill unit was blocked by the model wait"
                assert clock.replay_now() == initial
                return outcome

            def _process_pending_fills(self):
                assert entered.is_set() and clock.state == "PAUSED"
                monotonic[0] += 30.0
                assert clock.replay_now() == initial
                pumps.append(True)
                release.set()
                if fail_pump:
                    raise RuntimeError("CONTROLLED_FILL_FAILURE")

        kwargs = {
            "execution_mode": "FIVE_ROLE_TEAM", "stop_event": None,
            "on_complete": completed.append,
        }
        if fail_pump:
            with pytest.raises(RuntimeError, match="CONTROLLED_FILL_FAILURE"):
                BacktestRunner._tick_replay_application(WaitingApplication(), tick_clock, clock, **kwargs)
        else:
            assert BacktestRunner._tick_replay_application(
                WaitingApplication(), tick_clock, clock, **kwargs,
            ) is outcome
        assert pumps and completed == [outcome]
        assert clock.state == "RUNNING" and clock.replay_now() == initial
