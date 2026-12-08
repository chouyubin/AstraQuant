from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pytest

import aq_next.paper_account_config as account_config
import aq_next.research.team_factory as factory_module
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import BudgetKind
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import TrustedCapacityRegistry


_FIXTURE_SPEC = spec_from_file_location(
    "team_factory_config_snapshot_fixture",
    Path(__file__).with_name("test_paper_account_config_v5.py"),
)
assert _FIXTURE_SPEC is not None and _FIXTURE_SPEC.loader is not None
_FIXTURE = module_from_spec(_FIXTURE_SPEC)
_FIXTURE_SPEC.loader.exec_module(_FIXTURE)


def _config4() -> dict:
    minimal = _FIXTURE._minimal()
    minimal.pop("simulation_closeout_policy_id")
    request = account_config.derive_account_request(
        minimal,
        account_id=_FIXTURE._ACCOUNT_ID,
        initial_cash="100000.00",
    )
    normalized = account_config._normalize_request(
        request,
        account_id=_FIXTURE._ACCOUNT_ID,
        initial_cash="100000.00",
    )
    return account_config._build_body(
        command_key="factory-config4-snapshot",
        request={
            **normalized,
            "account_id": _FIXTURE._ACCOUNT_ID,
            "initial_cash": "100000.00",
        },
    )


def _prepare(factory, configuration: dict, task_id: str):
    now = datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8)))
    task = ResearchTask(
        task_id=task_id,
        snapshot_id="snapshot-factory-config-snapshot",
        strategy_version=configuration["strategy_version"],
        instrument_ids=tuple(configuration["symbols"]),
        evidence_refs=(),
        created_at=now.isoformat(),
        expires_at=(now + timedelta(minutes=20)).isoformat(),
        data_origin="CONTROLLED_SOURCE_FIXTURE",
        decision_schema_version=2,
    )
    return factory.prepare(
        task,
        {"snapshot_hash": "a" * 64},
        (),
        trusted_runtime_identity={
            "account_id": configuration["account_id"],
            "profile_id": "paper-profile:factory-config-snapshot",
            "account_profile_binding_id": "paper-account-profile:factory-config-snapshot",
        },
        model_grant_identity=(
            configuration["model_grant_id"],
            configuration["model_grant_version"],
            configuration["model_account_id"],
            BudgetKind.MODEL,
        ),
    )


def _make_factory(tmp_path, monkeypatch):
    router_calls = []

    class Router:
        def __init__(self, **kwargs):
            router_calls.append(kwargs)

    class Runner:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    monkeypatch.setattr(factory_module, "TrustedTeamRoleRouter", Router)
    monkeypatch.setattr(factory_module, "ResearchTeamRunner", Runner)
    profile = tmp_path / "profile"
    profile.mkdir()
    return profile, router_calls


@pytest.mark.parametrize("keep_guard", [True, False])
def test_d041_original_factory_and_discovered_candidate_cannot_drop_dispatch_guard(
    tmp_path, monkeypatch, isolated_profile_lease_factory, keep_guard,
):
    from types import SimpleNamespace
    configuration = _config4()
    profile, router_calls = _make_factory(tmp_path, monkeypatch)
    store = TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile))
    guard = lambda context: "PERSONAL_RESEARCH_POLICY_REVOKED"
    now = datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8)))
    def construct(config, callback):
        return factory_module.PaperTeamRunnerFactory(
            profile_dir=profile, configuration=config, record_store=store,
            route_clients={"controlled": SimpleNamespace(budget_store=object())},
            capacity_registry=TrustedCapacityRegistry(),
            clock=lambda: ClockReading(now, now, "CONTROLLED_D041_FACTORY"), clock_ready=lambda: True,
            personal_research_dispatch_guard=callback,
        )
    factory = construct(configuration, guard)
    _prepare(factory, configuration, "d041-original")
    assert router_calls[-1]["personal_research_dispatch_guard"] is guard
    candidate_config = deepcopy(configuration)
    candidate_config["team_role_routes"][0]["primary"]["requested_model_id"] = "qwen3.6-discovered"
    candidate_config["digest"] = "e" * 64
    candidate = construct(candidate_config, guard if keep_guard else None)
    revoked = []
    owner = SimpleNamespace(revoke_all=lambda: revoked.append(True))
    factory._model_fallback_factory_builder = lambda **kwargs: (candidate, owner)
    callback = factory._model_fallback_callback(
        trusted_runtime_identity={"account_id": configuration["account_id"]},
        model_grant_identity=(configuration["model_grant_id"], configuration["model_grant_version"],
                              configuration["model_account_id"], BudgetKind.MODEL),
    )
    callback("market_analyst", "controlled-request")
    if keep_guard:
        assert factory.model_fallback_status()["status"] == "PENDING_NEXT_RUN"
        _prepare(factory, configuration, "d041-discovered")
        assert router_calls[-1]["personal_research_dispatch_guard"] is guard
        assert router_calls[-1]["binding"]["roles"][0]["primary"]["requested_model_id"] == "qwen3.6-discovered"
        assert revoked == []
    else:
        assert factory.model_fallback_status()["reason_code"] == "MODEL_FALLBACK_CANDIDATE_UNAVAILABLE"
        assert not factory._has_pending_model_fallback()
        assert revoked == [True]


@pytest.mark.parametrize("schema", ["AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5"])
def test_factory_snapshots_nested_configuration_before_caller_mutation(
    tmp_path, monkeypatch, schema,
 *, isolated_profile_lease_factory):
    configuration = (
        _config4()
        if schema == "AQN-PAPER-ACCOUNT-CONFIG/4"
        else _FIXTURE._body(_FIXTURE._derive5())
    )
    expected = deepcopy(configuration)
    profile, router_calls = _make_factory(tmp_path, monkeypatch)
    factory = factory_module.PaperTeamRunnerFactory(
        profile_dir=profile,
        configuration=configuration,
        record_store=TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile)),
        route_clients={},
        capacity_registry=TrustedCapacityRegistry(),
        clock=lambda: ClockReading(
            datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8))),
            datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8))),
            "CONTROLLED_FACTORY_CONFIG_SNAPSHOT",
        ),
        clock_ready=lambda: True,
    )

    configuration["team_role_routes"][0]["primary"]["requested_model_id"] = "caller-mutated-model"
    if schema == "AQN-PAPER-ACCOUNT-CONFIG/5":
        configuration["execution_bundle"]["policy_manifest"]["rules"][0]["max_quantity"] = 999

    _prepare(factory, expected, f"factory-config-snapshot-{schema[-1]}")
    binding = router_calls[0]["binding"]
    assert binding["preset_digest"] == expected["digest"]
    assert binding["roles"][0]["primary"] == expected["team_role_routes"][0]["primary"]


@pytest.mark.parametrize("schema", ["AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5"])
def test_mutating_returned_binding_cannot_change_next_prepare(tmp_path, monkeypatch, schema, *, isolated_profile_lease_factory):
    configuration = (
        _config4()
        if schema == "AQN-PAPER-ACCOUNT-CONFIG/4"
        else _FIXTURE._body(_FIXTURE._derive5())
    )
    expected_route = deepcopy(configuration["team_role_routes"][0]["primary"])
    profile, router_calls = _make_factory(tmp_path, monkeypatch)
    factory = factory_module.PaperTeamRunnerFactory(
        profile_dir=profile,
        configuration=configuration,
        record_store=TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile)),
        route_clients={},
        capacity_registry=TrustedCapacityRegistry(),
        clock=lambda: ClockReading(
            datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8))),
            datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8))),
            "CONTROLLED_FACTORY_CONFIG_SNAPSHOT",
        ),
        clock_ready=lambda: True,
    )

    first = _prepare(factory, configuration, f"factory-returned-binding-{schema[-1]}-1")
    first.binding["roles"][0]["primary"]["requested_model_id"] = "returned-binding-mutated-model"
    first.binding["roles"][0]["fallbacks"].append({"unexpected": True})
    _prepare(factory, configuration, f"factory-returned-binding-{schema[-1]}-2")

    assert len(router_calls) == 2
    assert router_calls[1]["binding"]["roles"][0]["primary"] == expected_route
    assert router_calls[1]["binding"]["roles"][0]["fallbacks"] == configuration["team_role_routes"][0]["fallbacks"]


def test_factory_rejects_non_json_configuration_before_router_creation(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    configuration = _FIXTURE._body(_FIXTURE._derive5())
    configuration["team_role_routes"][0]["primary"]["request_options"]["temperature"] = object()
    profile, router_calls = _make_factory(tmp_path, monkeypatch)

    with pytest.raises(factory_module.PaperTeamFactoryError) as rejected:
        factory_module.PaperTeamRunnerFactory(
            profile_dir=profile,
            configuration=configuration,
            record_store=TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile)),
            route_clients={},
            capacity_registry=TrustedCapacityRegistry(),
            clock=lambda: None,
            clock_ready=lambda: True,
        )

    assert rejected.value.args == ("TEAM_FACTORY_CONFIGURATION_INVALID",)
    assert router_calls == []
