"""Replay child configuration keeps original route gates and source custody."""
from contextlib import ExitStack
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from aq_next.paper_account_config import PaperAccountConfigError, validate_config4_current_bindings
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.team_model_config import (
    default_team_model_config, resolve_team_model_routes, route_binding_identity,
)


@pytest.fixture
def context(tmp_path, monkeypatch):
    child, source = tmp_path / "child", tmp_path / "source"
    child.mkdir()
    source.mkdir()
    with ExitStack() as stack:
        child_lease = stack.enter_context(ProfileLease.acquire(child))
        source_lease = stack.enter_context(ProfileLease.acquire(source))
        config = LLMProviderConfig(
            provider_type="openai-compatible", enabled=True,
            base_url="http://127.0.0.1:1234/v1", deployment="USER_CONFIGURED_LOCAL",
            protocol="openai-chat-completions", quick_model="controlled",
            deep_model="controlled", api_key_ref="AQN_MODEL_API_KEY",
        )
        team = default_team_model_config()
        calls = []

        def load(root, *, expected_model, profile_lease):
            calls.append((root, profile_lease))
            assert root == source and profile_lease is source_lease
            return SimpleNamespace(config=config, provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE", api_key="")

        class Settings:
            def __init__(self, root, *, profile_lease):
                assert root == source and profile_lease is source_lease

            def team_model_settings(self):
                return team, True

        monkeypatch.setattr("aq_next.providers.configured_model.load_configured_model", load)
        monkeypatch.setattr("aq_next.providers.settings.LLMSettingsStore", Settings)
        monkeypatch.setattr(
            "aq_next.data.paper_market_data.registered_minute_bar_source_provider_contract_ids",
            lambda: ("CONTROLLED_SOURCE/1",),
        )
        roles = resolve_team_model_routes(asdict(config), team)
        request = {
            "research_team_role_spec_version": "research-team-roles@2",
            "minute_bar_source_provider_contract_ids": ["CONTROLLED_SOURCE/1"],
            "model_name": "controlled", "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "team_role_routes": [dict(role_id=r["role_id"], primary=route_binding_identity(r["primary"]),
                                      fallbacks=[route_binding_identity(f) for f in r["fallbacks"]]) for r in roles],
        }
        yield child, source, child_lease, source_lease, request, calls


def validate(context, **changes):
    child, source, child_lease, source_lease, request, _ = context
    kwargs = dict(profile_lease=child_lease, model_source_profile=source, model_source_lease=source_lease)
    kwargs.update(changes)
    validate_config4_current_bindings(child, request, **kwargs)


def test_parent_connection_validates_without_copying_into_child(context):
    validate(context)
    child, source, _, source_lease, _, calls = context
    assert calls == [(source, source_lease)]
    assert not (child / "settings.json").exists()
    assert not (child / "model-budget.sqlite3").exists()


@pytest.mark.parametrize("defect", ["route", "source"])
def test_parent_owner_does_not_bypass_original_binding_gates(context, defect):
    request = context[4]
    if defect == "route":
        request["team_role_routes"][0]["primary"]["requested_model_id"] = "not-selected"
        expected = "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"
    else:
        request["minute_bar_source_provider_contract_ids"] = ["UNREGISTERED/1"]
        expected = "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"
    with pytest.raises(PaperAccountConfigError, match=expected):
        validate(context)


@pytest.mark.parametrize("defect", ["missing", "mismatch", "closed"])
def test_parent_custody_failure_precedes_settings_read(context, defect):
    if defect == "closed":
        context[3].close()
        kwargs = {}
    else:
        kwargs = {"model_source_lease": None if defect == "missing" else context[2]}
    with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_MODEL_SOURCE_BINDING_INVALID"):
        validate(context, **kwargs)
    assert context[5] == []


def test_empty_daily_selection_still_rejected_without_replay_owner(context):
    context[4]["minute_bar_source_provider_contract_ids"] = []
    with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"):
        validate(context)
    assert context[5] == []


def test_workbench_team_callbacks_are_lazy_and_child_bound(tmp_path, monkeypatch):
    from aq_next import backtest_runner
    from aq_next.providers import settings
    from aq_next.workbench import Workbench

    source = tmp_path / "parent"
    run_id = "bt-20261027T010000Z-12345678"
    child = source / "backtest" / run_id
    child.mkdir(parents=True)
    config = LLMProviderConfig(provider_type="openai-compatible", enabled=True,
        deployment="USER_CONFIGURED_LOCAL", quick_model="controlled", deep_model="controlled")
    reads = []
    with ProfileLease.acquire(source) as source_lease, ProfileLease.acquire(child) as child_lease:
        class Settings:
            def __init__(self, root, *, profile_lease):
                assert root == source and profile_lease is source_lease

            def _legacy_config(self):
                reads.append("public")
                return asdict(config)

            def team_model_settings(self):
                return default_team_model_config(), False

            def connection_settings(self):
                pytest.fail("public callback must not read credentials")

        market = object()
        def replay_sources(value, *, profile_dir, profile_lease):
            assert value is market and profile_dir == child and profile_lease is child_lease
            return ()
        monkeypatch.setattr(settings, "LLMSettingsStore", Settings)
        monkeypatch.setattr(backtest_runner, "replay_team_source_contract_ids", replay_sources, raising=False)
        bench = object.__new__(Workbench)
        bench.root, bench._profile_lease = source, source_lease
        prepare, resources = bench._backtest_team_factories()
        assert reads == [] and callable(resources)
        context = dict(profile_dir=child, profile_lease=child_lease, backtest_id=run_id,
            account_id="controlled-child", replay_clock=object(), snapshot_store=object(),
            market_data=market, strategy_config={})
        result = prepare(base_configuration={"max_cash_fraction": "0.2"}, **context)
        assert set(result) == {"research_team_role_spec_version", "team_role_routes",
            "minute_bar_source_provider_contract_ids", "model_name", "model_provider_id"}
        assert result["minute_bar_source_provider_contract_ids"] == []
        assert len(result["team_role_routes"]) == 5
        assert not (child / "settings.json").exists()
        context["profile_lease"] = source_lease
        reads.clear()
        with pytest.raises(ValueError, match="BACKTEST_TEAM_PROFILE_BINDING_INVALID"):
            prepare(base_configuration={}, **context)
        assert reads == []
