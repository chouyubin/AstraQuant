"""CONTROLLED CONFIG/7 factory cold-validation and static-binding checks."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from threading import RLock
from types import SimpleNamespace

import pytest

import aq_next.paper_account_config as account_config
from aq_next.paper_application import PaperApplication
import aq_next.research.team_factory as factory_module
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import BudgetKind
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import TrustedCapacityRegistry
from test_daily_account_config import body as daily_body
from test_paper_account_config_v6_static import _body6, _derive6


TZ = timezone(timedelta(hours=8))


def _task(configuration, task_id):
    now = datetime(2026, 11, 4, 9, 0, tzinfo=TZ)
    return ResearchTask(
        task_id=task_id,
        snapshot_id="snapshot-controlled-config7",
        strategy_version=configuration["strategy_version"],
        instrument_ids=tuple(configuration["symbols"]),
        evidence_refs=(),
        created_at=now.isoformat(),
        expires_at=(now + timedelta(minutes=20)).isoformat(),
        data_origin="CONTROLLED_SOURCE_FIXTURE",
        decision_schema_version=2,
    )


def _factory(
    tmp_path,
    configuration,
    *,
    isolated_profile_lease_factory,
    route_clients=None,
    monkeypatch=None,
    capture=None,
):
    if monkeypatch is not None:
        class _Router:
            def __init__(self, **kwargs):
                if capture is not None:
                    capture["router"] = kwargs

        class _Runner:
            def __init__(self, **kwargs):
                if capture is not None:
                    capture["runner"] = kwargs

        monkeypatch.setattr(factory_module, "TrustedTeamRoleRouter", _Router)
        monkeypatch.setattr(factory_module, "ResearchTeamRunner", _Runner)

    profile = tmp_path / "controlled-config7-factory"
    profile.mkdir(parents=True, exist_ok=True)
    lease = isolated_profile_lease_factory(profile)
    store = TeamRecordStore(profile, profile_lease=lease)
    now = datetime(2026, 11, 4, 9, 0, tzinfo=TZ)
    return factory_module.PaperTeamRunnerFactory(
        profile_dir=profile,
        configuration=configuration,
        record_store=store,
        route_clients={} if route_clients is None else route_clients,
        capacity_registry=TrustedCapacityRegistry(),
        clock=lambda: ClockReading(now, now, "CONTROLLED_CONFIG7_FACTORY_TEST"),
        clock_ready=lambda: True,
    )


def _prepare(factory, configuration, task_id, **kwargs):
    return factory.prepare(
        _task(configuration, task_id),
        {"snapshot_hash": "a" * 64, "fixture": "controlled"},
        (),
        trusted_runtime_identity={
            "account_id": configuration["account_id"],
            "profile_id": "paper-profile:controlled",
            "account_profile_binding_id": "paper-account-profile:controlled",
        },
        model_grant_identity=(
            configuration["model_grant_id"],
            configuration["model_grant_version"],
            configuration["model_account_id"],
            BudgetKind.MODEL,
        ),
        **kwargs,
    )


def test_config7_activation_is_shared_before_news_and_router_construction(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    configuration = daily_body()
    capture = {}
    factory = _factory(tmp_path, configuration, isolated_profile_lease_factory=isolated_profile_lease_factory,
                       monkeypatch=monkeypatch, capture=capture)
    capability = object()

    def issue(**kwargs):
        capture["news_binding"] = kwargs["binding"]
        return capability

    factory._disclosure_registry = SimpleNamespace(issue_dispatch_capability=issue)
    activation = {
        "preset_ref": {"preset_id": "controlled-preset", "version": 1},
        "preset_digest": "b" * 64, "activation_task_key": "controlled-activation",
        "activation_command_key": "controlled-command", "schedule_id": "controlled-schedule",
        "manifest_version": 1, "scheduled_for": "2026-11-04T09:00:00+08:00",
        "activation_generation": 1, "configuration_digest": configuration["digest"],
        "qualification_report_digest": "c" * 64, "request_digest": "d" * 64,
    }
    context = _prepare(factory, configuration, "controlled-v3-task", preset_activation_binding=activation)
    binding = dict(context.binding)
    assert binding["schema_id"] == "AQN-TEAM-RESEARCH-BINDING/3"
    assert binding["preset_digest"] == activation["preset_digest"]
    assert binding["configuration_digest"] == configuration["digest"]
    assert binding == capture["news_binding"] == capture["router"]["binding"]
    assert capture["router"]["news_dispatch_capability"] is capability
    assert capture["runner"]["news_dispatch_capability"] is capability
    from aq_next.research.team_binding import build_activated_team_binding
    assert build_activated_team_binding(binding, task_id="controlled-v3-task", activation=activation) == binding

    capture.clear()
    with pytest.raises(factory_module.PaperTeamFactoryError, match="TEAM_FACTORY_BINDING_INVALID"):
        _prepare(factory, configuration, "controlled-v3-invalid",
                 preset_activation_binding={**activation, "configuration_digest": "0" * 64})
    assert capture == {}  # Reject foreign configuration before either consumer exists.


def test_config7_full_cold_body_is_consumed_by_factory_static_binding(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    configuration = daily_body()
    capture = {}
    factory = _factory(
        tmp_path,
        configuration,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
        monkeypatch=monkeypatch,
        capture=capture,
    )
    context = _prepare(factory, configuration, "controlled-config7-task")

    assert context.record_store is factory.record_store
    assert capture["router"]["record_store"] is factory.record_store
    assert capture["router"]["route_clients"] == {}
    assert capture["router"]["binding"]["account_id"] == configuration["account_id"]
    assert capture["router"]["binding"]["strategy_version"] == configuration["strategy_version"]
    assert capture["router"]["binding"]["preset_digest"] == configuration["digest"]
    assert [row["role_id"] for row in capture["router"]["binding"]["roles"]] == list(
        MODEL_ROLE_IDS
    )
    assert capture["router"]["binding"]["role_spec_version"] == ROLE_SPEC_VERSION
    assert capture["router"]["binding"]["roles"][0]["primary"] == (
        configuration["team_role_routes"][0]["primary"]
    )
    with pytest.raises(factory_module.PaperTeamFactoryError) as wrong_account:
        _prepare(
            factory,
            dict(configuration, account_id="CONTROLLED-OTHER-ACCOUNT"),
            "controlled-config7-wrong-account",
        )
    assert wrong_account.value.code == "TEAM_FACTORY_IDENTITY_MISMATCH"
    with pytest.raises(factory_module.PaperTeamFactoryError) as wrong_strategy:
        _prepare(
            factory,
            dict(configuration, strategy_version="controlled-other-strategy"),
            "controlled-config7-wrong-strategy",
        )
    assert wrong_strategy.value.code == "TEAM_FACTORY_IDENTITY_MISMATCH"
    snapshot = json.loads(factory._configuration_json)
    assert snapshot["schema"] == account_config.SCHEMA_V7
    assert snapshot["daily_bar_source_provider_contract_ids"]
    assert not {
        "minute_bar_source_provider_contract_ids",
        "execution_bundle",
        "phase_execution_binding",
    } & set(snapshot)


def test_config7_missing_actual_route_clients_and_host_qualification_stay_not_ready_without_model_calls(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    import aq_next.providers.budgeted as budgeted

    configuration = daily_body()
    factory = _factory(
        tmp_path,
        configuration,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    model_calls = []

    def forbidden_model(*_args, **_kwargs):
        model_calls.append("model")
        raise AssertionError("CONTROLLED CONFIG/7 status must not call a model")

    monkeypatch.setattr(budgeted, "_default_opener", forbidden_model)
    with pytest.raises(factory_module.PaperTeamFactoryError) as rejected:
        _prepare(factory, configuration, "controlled-config7-not-ready")
    assert rejected.value.code == "TEAM_FACTORY_BINDING_INVALID"
    assert factory._route_clients == {}
    assert factory._capacity_registry.capacity_owner is None

    class _Runtime:
        _ledger = None

        @staticmethod
        def status():
            return {
                "mode": "PAPER",
                "broker_capability": False,
                "live_capability": False,
                "ledger": {},
            }

    class _Scheduler:
        @staticmethod
        def emergency_stop_status():
            return {"active": False}

        @staticmethod
        def status():
            return {
                "mode": "PAPER",
                "broker_capability": False,
                "live_capability": False,
            }

    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._closed = False
    app._runtime = _Runtime()
    app._scheduler = _Scheduler()
    app._prepare_host_recovery = lambda: {
        "validated": False,
        "code": "PAPER_HOST_RECOVERY_REQUIRED",
    }
    app._risk_hub_error = None
    app._spec = SimpleNamespace(
        model_ready=False,
        real_data_ready=False,
        trusted_clock_ready=False,
        paper_fill_ready=False,
        policy=SimpleNamespace(policy_id=configuration["policy_id"]),
        account_id=configuration["account_id"],
        account_configuration_digest=configuration["digest"],
        account_configuration_schema=configuration["schema"],
    )
    app._runtime_qualification_status = lambda: None
    app._risk_snapshot_day = None
    app._risk_snapshot_error = None
    app._risk_components = None
    app._risk_recovery_error = None
    app._risk_recovery_checks = ()
    app._safe15_status = {}
    app._research_team_runner_factory = factory
    # The current host resource seam has no CONFIG/7 qualification owner yet.
    app._research_team_readiness = "NOT_CONFIGURED"
    app._team_runner = None
    app._profile_lease = None
    app._runtime_qualification_resources = None
    app._auto_tick = False
    app._scheduler_thread = None
    app._last_worker_error = lambda: None
    app._evidence_backoff = SimpleNamespace(snapshot=lambda: ())
    app._limited_analysis_request_candidate = (
        lambda _state, expected_context=None: {"status": "UNAVAILABLE"}
    )

    status = app.status()
    assert status["status"] == "NOT_READY"
    assert status["research_team"]["readiness"] == "NOT_CONFIGURED"
    assert status["research_team"]["enabled"] is True
    assert model_calls == []


def test_config7_resigned_tampers_are_rejected_before_router(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    mutations = ("bundle", "risk", "source", "account", "legacy_fields")
    for index, mutation in enumerate(mutations):
        configuration = daily_body()
        if mutation == "bundle":
            configuration["daily_execution_bundle"]["policy_manifest"]["known_at"] = (
                "2026-11-05T00:00:00+08:00"
            )
        elif mutation == "risk":
            configuration["minimum_listing_calendar_months"] = 11
        elif mutation == "source":
            configuration["daily_bar_source_provider_contract_ids"] = [
                "CONTROLLED-OTHER"
            ]
        elif mutation == "account":
            configuration["account_id"] = "CONTROLLED-OTHER-ACCOUNT"
        else:
            configuration["minute_bar_source_provider_contract_ids"] = [
                "CONTROLLED-MINUTE-SOURCE"
            ]
            configuration["phase_execution_binding"] = {
                "schema": account_config.PHASE_CONSUMER_BINDING_SCHEMA,
            }
            configuration["daily_execution_bundle"]["schema"] = (
                account_config.EXECUTION_BUNDLE_SCHEMA_V2
            )
        configuration["digest"] = account_config._body_digest(configuration)

        router_calls = []
        with pytest.raises(factory_module.PaperTeamFactoryError) as rejected:
            _factory(
                tmp_path / f"tamper-{index}",
                configuration,
                isolated_profile_lease_factory=isolated_profile_lease_factory,
                monkeypatch=monkeypatch,
                capture={"router": router_calls},
            )
        assert rejected.value.code == "TEAM_FACTORY_CONFIGURATION_INVALID"
        assert router_calls == []


def test_config6_static_factory_compatibility_is_unchanged(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    configuration = _body6(_derive6())
    capture = {}
    factory = _factory(
        tmp_path / "config6",
        configuration,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
        monkeypatch=monkeypatch,
        capture=capture,
    )
    context = _prepare(factory, configuration, "controlled-config6-compat")

    assert context.record_store is factory.record_store
    assert capture["router"]["binding"]["preset_digest"] == configuration["digest"]
    assert capture["router"]["binding"]["roles"][0]["primary"] == (
        configuration["team_role_routes"][0]["primary"]
    )
    snapshot = json.loads(factory._configuration_json)
    assert snapshot["schema"] == account_config.SCHEMA_V6
    assert snapshot["phase_execution_binding"] == (
        configuration["phase_execution_binding"]
    )
    assert "daily_execution_bundle" not in snapshot
