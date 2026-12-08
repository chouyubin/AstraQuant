"""New replay-resource boundaries with original stores, clients and factory.

Only model HTTP transport is controlled. No configured service, credential,
current disclosure provider or previous test suite is called by these tests.
"""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from types import MappingProxyType

import pytest

import test_team_role_router as router_fixtures
import test_research_team_v2_five_roles as team_fixtures
from aq_next.contracts import digest
from aq_next.data.equity_disclosures import (
    EquityDisclosureProviderRegistry, REQUIRED_LOCAL_USES, build_runtime_news_resolution_entry,
)
from aq_next.data.snapshots import Snapshot, SnapshotSource, SourceOrigin
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import (
    BudgetGrant, BudgetKind, BudgetStore, BudgetedModelClient, BudgetedProviderError,
    EvidenceOrigin, ModelLocation, ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.replay_team import (
    ReplayTeamResourcesError, bind_replay_team_resources, replay_team_configuration_fields,
)
from aq_next.research.team import MODEL_ROLE_IDS, ROLE_SPEC_VERSION, RUN_LIMITED_ANALYSIS, ResearchTeamError
from aq_next.research.team_factory import PaperTeamRunnerFactory
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry
from aq_next.runtime import ApplicationRuntime


def _source_configuration():
    roles = [{
        "role_id": role_id,
        "primary": router_fixtures._route(model=f"controlled-{role_id}"),
        "fallbacks": [],
    } for role_id in MODEL_ROLE_IDS]
    return {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/4", "account_id": "parent-account",
        "model_grant_id": "parent-model-grant", "model_account_id": "parent-account",
        "model_grant_version": 9, "policy_id": "parent-policy", "policy_digest": "d" * 64,
        "digest": "c" * 64, "strategy_version": "parent-strategy",
        "research_team_role_spec_version": ROLE_SPEC_VERSION, "team_role_routes": roles,
        "model_name": roles[0]["primary"]["requested_model_id"],
        "model_provider_id": roles[0]["primary"]["provider_id"],
        "minute_bar_source_provider_contract_ids": ["parent-current-source"],
    }


def _resources(tmp_path, isolated_profile_lease_factory, *, name="child", account_id="replay-child"):
    profile = tmp_path / name
    lease = isolated_profile_lease_factory(profile)
    grant_id = "paper-model-grant-" + hashlib.sha256(account_id.encode()).hexdigest()[:24]
    fields = replay_team_configuration_fields(
        account_id=account_id, source_configuration=_source_configuration(),
        minute_bar_source_provider_contract_ids=("CONTROLLED-HISTORICAL-BARS",),
    )
    configuration = {
        **fields, "schema": "AQN-PAPER-ACCOUNT-CONFIG/4", "account_id": account_id,
        "model_account_id": account_id, "model_grant_id": grant_id, "model_grant_version": 1,
        "strategy_version": "strategy@1", "digest": "e" * 64,
    }
    point = datetime.fromisoformat(team_fixtures.NOW)
    clock = lambda: ClockReading(point, point, "REPLAY_BACKTEST_CLOCK")
    records = TeamRecordStore(profile, profile_lease=lease)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(BudgetGrant(
        grant_id, 1, account_id, BudgetKind.MODEL, "TEST_UNITS",
        Decimal("100"), Decimal("1"), 100, 512, 100_000,
    ))
    task = team_fixtures._task(team_fixtures._evidence(with_news=False))
    clients, openers, qualifications = {}, {}, []
    for row in fields["team_role_routes"]:
        route = row["primary"]
        route_digest = digest(route)
        opener = router_fixtures._TeamRoleOpener(task)
        openers[row["role_id"]] = opener
        client = BudgetedModelClient(
            store=budget, grant_id=grant_id,
            provider_config=LLMProviderConfig(
                provider_type="openai-compatible", base_url=route["endpoint_identity"],
                quick_model=route["requested_model_id"], deep_model=route["requested_model_id"],
                protocol=route["protocol"], deployment=route["deployment"], api_key_ref=route["credential_ref"],
                timeout=route["timeout_seconds"], max_retries=0,
                max_output_tokens=route["capacity"]["output_tokens"],
                max_input_bytes=route["capacity"]["max_input_bytes"], compatibility_profile="CONTROLLED_TEST",
            ),
            api_key=None, evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"]),
            request_worst_cost=Decimal("1"), max_output_tokens=route["capacity"]["output_tokens"],
            timeout_seconds=route["timeout_seconds"], max_response_bytes=route["capacity"]["max_response_bytes"],
            opener=opener, enforce_budget=True,
        )
        clients[route_digest] = client
        qualifications.append(CapacityQualification.for_bound_route(route, router_fixtures._counter))
    factory = PaperTeamRunnerFactory(
        profile_dir=profile, configuration=configuration, record_store=records, route_clients=clients,
        capacity_registry=TrustedCapacityRegistry(qualifications), clock=clock, clock_ready=lambda: True,
    )
    closed = []
    closers = (lambda: closed.append("original-model-owner"),)
    args = {
        "profile_dir": profile, "profile_lease": lease,
        "backtest_id": "bt-20260914T180000Z-1234abcd", "configuration": configuration,
        "replay_clock": clock, "budget_client": next(iter(clients.values())),
        "team_runner_factory": factory, "team_record_store": records,
        "research_team_readiness": "CONTROLLED_REPLAY_RESOURCES", "resource_closers": closers,
    }
    return args, budget, clients, openers, closed


def test_replay_public_role_fields_are_exact_five_and_detached_from_parent_identity():
    source = _source_configuration()
    original = deepcopy(source)
    fields = replay_team_configuration_fields(
        account_id="child-new-account", source_configuration=source,
        minute_bar_source_provider_contract_ids=("HISTORICAL-BARS", "HISTORICAL-FALLBACK"),
    )
    assert set(fields) == {
        "research_team_role_spec_version", "team_role_routes", "model_name", "model_provider_id",
        "minute_bar_source_provider_contract_ids",
    }
    assert [row["role_id"] for row in fields["team_role_routes"]] == list(MODEL_ROLE_IDS)
    assert fields["team_role_routes"] == original["team_role_routes"]
    assert fields["minute_bar_source_provider_contract_ids"] == ["HISTORICAL-BARS", "HISTORICAL-FALLBACK"]
    assert source == original
    fields["team_role_routes"][0]["primary"]["request_options"]["controlled"] = "child-only"
    assert source == original
    source["team_role_routes"][1]["primary"]["requested_model_id"] = "parent-changed"
    assert fields["team_role_routes"][1]["primary"] == original["team_role_routes"][1]["primary"]

    for routes in (original["team_role_routes"][:-1], original["team_role_routes"] + [original["team_role_routes"][0]],
                   list(reversed(original["team_role_routes"]))):
        with pytest.raises(ReplayTeamResourcesError, match="REPLAY_TEAM_CONFIGURATION_INVALID"):
            replay_team_configuration_fields(
                account_id="child-new-account", source_configuration={**original, "team_role_routes": routes},
                minute_bar_source_provider_contract_ids=["HISTORICAL-BARS"],
            )
    for sources in ([], ()):
        assert replay_team_configuration_fields(
            account_id="child-new-account", source_configuration=original,
            minute_bar_source_provider_contract_ids=sources,
        )["minute_bar_source_provider_contract_ids"] == []
    for sources in (["same", "same"], "HISTORICAL-BARS", [True]):
        with pytest.raises(ReplayTeamResourcesError, match="REPLAY_TEAM_SOURCE_BINDING_INVALID"):
            replay_team_configuration_fields(
                account_id="child-new-account", source_configuration=original,
                minute_bar_source_provider_contract_ids=sources,
            )


def test_replay_binding_retains_original_child_owners_and_rejects_parent_or_current_resources(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    args, budget, clients, openers, closed = _resources(tmp_path, isolated_profile_lease_factory)
    original_configuration = deepcopy(args["configuration"])
    original_factory = args["team_runner_factory"]
    result = bind_replay_team_resources(**args)
    assert result.budget_client is args["budget_client"]
    assert type(result.team_runner_factory) is PaperTeamRunnerFactory
    assert result.team_runner_factory is not original_factory
    assert original_factory.disclosure_registry is None
    assert type(result.team_runner_factory.disclosure_registry) is EquityDisclosureProviderRegistry
    assert result.team_runner_factory.disclosure_registry.provider_contract_ids == ()
    assert result.team_record_store is args["team_record_store"]
    assert result.resource_closers is args["resource_closers"]
    assert closed == []
    assert args["configuration"] == original_configuration
    assert json.loads(original_factory._configuration_json) == original_configuration
    assert json.loads(result.team_runner_factory._configuration_json) == original_configuration
    assert result.team_runner_factory.record_store is original_factory.record_store
    assert result.team_runner_factory._capacity_registry is original_factory._capacity_registry
    assert dict(result.team_runner_factory._route_clients) == dict(original_factory._route_clients)
    assert result.team_runner_factory._clock is args["replay_clock"]
    assert result.team_runner_factory._clock().origin == "REPLAY_BACKTEST_CLOCK"
    assert all(client.budget_store is budget for client in clients.values())
    expected_grant = (original_configuration["model_grant_id"], 1, original_configuration["account_id"], BudgetKind.MODEL)
    assert all(client.usage_grant_identity == expected_grant for client in clients.values())
    assert all(not opener.calls for opener in openers.values())
    assert budget.state(expected_grant[0]).used_calls == 0

    parent_args, parent_budget, parent_clients, parent_openers, parent_closed = _resources(
        tmp_path, isolated_profile_lease_factory, name="parent", account_id="parent-account",
    )
    for replacements, code in (
        ({"profile_dir": parent_args["profile_dir"]}, "REPLAY_TEAM_CONTEXT_INVALID"),
        ({"profile_lease": parent_args["profile_lease"]}, "REPLAY_TEAM_CONTEXT_INVALID"),
        ({"team_record_store": parent_args["team_record_store"]}, "REPLAY_TEAM_RESOURCE_BINDING_INVALID"),
        ({"budget_client": parent_args["budget_client"]}, "REPLAY_TEAM_RESOURCE_BINDING_INVALID"),
        ({"team_runner_factory": parent_args["team_runner_factory"]}, "REPLAY_TEAM_RESOURCE_BINDING_INVALID"),
        ({"configuration": {**original_configuration, "digest": "f" * 64}}, "REPLAY_TEAM_RESOURCE_BINDING_INVALID"),
        ({"resource_closers": list(args["resource_closers"])}, "REPLAY_TEAM_RESOURCES_NOT_READY"),
    ):
        with pytest.raises(ReplayTeamResourcesError, match=code):
            bind_replay_team_resources(**{**args, **replacements})
    wall_point = datetime.fromisoformat("2026-10-27T10:00:00+08:00")
    wall_clock = lambda: ClockReading(wall_point, wall_point, "CURRENT_TRUSTED_CLOCK")
    with pytest.raises(ReplayTeamResourcesError, match="REPLAY_TEAM_CONTEXT_INVALID"):
        bind_replay_team_resources(**{**args, "replay_clock": wall_clock})
    with monkeypatch.context() as scoped:
        scoped.setattr(original_factory, "_clock", wall_clock)
        with pytest.raises(ReplayTeamResourcesError, match="REPLAY_TEAM_RESOURCE_BINDING_INVALID"):
            bind_replay_team_resources(**args)
    with monkeypatch.context() as scoped:
        mixed_clients = dict(clients)
        mixed_clients[next(iter(mixed_clients))] = next(iter(parent_clients.values()))
        scoped.setattr(original_factory, "_route_clients", MappingProxyType(mixed_clients))
        with pytest.raises(ReplayTeamResourcesError, match="REPLAY_TEAM_RESOURCE_BINDING_INVALID"):
            bind_replay_team_resources(**args)
    with monkeypatch.context() as scoped:
        scoped.setattr(original_factory, "_disclosure_registry", EquityDisclosureProviderRegistry(()))
        with pytest.raises(ReplayTeamResourcesError, match="REPLAY_TEAM_CURRENT_DISCLOSURE_SOURCE_FORBIDDEN"):
            bind_replay_team_resources(**args)
    assert closed == parent_closed == []
    assert all(not opener.calls for opener in (*openers.values(), *parent_openers.values()))
    assert parent_budget.state(parent_args["configuration"]["model_grant_id"]).used_calls == 0
    result.resource_closers[0]()
    assert closed == ["original-model-owner"]
    budget.revoke_grant(expected_grant[0])
    with pytest.raises(BudgetedProviderError) as original_error:
        args["budget_client"].assert_usage_grant_active()
    with pytest.raises(BudgetedProviderError) as binding_error:
        bind_replay_team_resources(**args)
    assert binding_error.value.code == original_error.value.code


def test_replay_missing_sources_reach_original_limited_analysis_without_synthetic_intents(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    args, budget, clients, openers, closed = _resources(tmp_path, isolated_profile_lease_factory)
    resources = bind_replay_team_resources(**args)
    factory, records = resources.team_runner_factory, resources.team_record_store
    evidence = team_fixtures._evidence(with_news=False)
    evidence["entries"] = [row for row in evidence["entries"] if row["kind"] != "FINANCIAL"]
    cutoff = datetime.fromisoformat(evidence["knowledge_cutoff"])
    snapshot = Snapshot(
        schema="AQN-MARKET-SNAPSHOT/0.1", snapshot_id=evidence["snapshot_ref"], revision_id="controlled",
        supersedes=None, snapshot_at=cutoff, timezone="Asia/Shanghai", knowledge_cutoff=cutoff,
        source=SnapshotSource("CONTROLLED-HISTORICAL-BARS", SourceOrigin.SYNTHETIC, None, None, None),
        content_hash=evidence["snapshot_hash"], stored_path=args["profile_dir"] / "controlled-snapshot.json",
        instruments=(), calendar=(), raw_prices=(), research_prices=(), financials=(), event_responses=(), issues=(),
    )
    fetched = []

    def forbid_current_disclosures(*_args, **_kwargs):
        fetched.append(True)
        raise AssertionError("Historical replay must not fetch a current disclosure source")

    monkeypatch.setattr(EquityDisclosureProviderRegistry, "issue_coverage", forbid_current_disclosures)
    resolutions = factory.resolve_disclosure_resolutions(
        snapshot, (team_fixtures.INSTRUMENT,), required_uses=REQUIRED_LOCAL_USES,
    )
    resolution = resolutions[team_fixtures.INSTRUMENT]
    assert resolution.status == "SOURCE_NOT_CONFIGURED"
    assert resolution.coverage is None
    assert resolution.knowledge_cutoff == evidence["knowledge_cutoff"]
    evidence["entries"].append(build_runtime_news_resolution_entry(evidence["snapshot_hash"], resolution))
    task = team_fixtures._task(evidence)
    for opener in openers.values():
        opener.task = task
    original_response = router_fixtures._team_response

    def limited_response(role_id, messages, role_task):
        response = json.loads(original_response(role_id, messages, role_task))
        role_binding = json.loads(messages[1]["content"].split("\n", 1)[0])
        if "analysis_scope" in role_binding:
            assert role_binding["analysis_scope"]["execution_eligible"] is False
            response["direction"] = "ABSTAIN"
        return json.dumps(response)

    monkeypatch.setattr(router_fixtures, "_team_response", limited_response)
    configuration = args["configuration"]
    context = factory.prepare(
        task, evidence, task.evidence_refs,
        trusted_runtime_identity={
            "account_id": configuration["account_id"], "profile_id": "controlled-replay-profile",
            "account_profile_binding_id": "controlled-replay-account-binding",
        },
        model_grant_identity=args["budget_client"].usage_grant_identity,
    )
    assert context.binding["created_at"] == team_fixtures.NOW
    assert context.binding["expires_at"] == task.expires_at
    assert context.clock_reading().origin == "REPLAY_BACKTEST_CLOCK"
    assert context.runner._role_router._require_model_credential_binding is True
    result = context.runner.run(
        task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
        now=context.binding_reading.upper.isoformat(),
        completion_clock=lambda: context.clock_reading().upper.isoformat(),
        local_projection=ApplicationRuntime._team_v2_reference_projection, team_binding=context.binding,
    )
    assert result.run_record.status == RUN_LIMITED_ANALYSIS
    assert result.intents == () and result.synthesis_receipt is None
    with pytest.raises(ResearchTeamError, match="only a completed synthesis"):
        context.runner.finalize_run(result.run_record, "forbidden-financial-result")
    assert fetched == closed == []
    assert args["team_runner_factory"].disclosure_registry is None
    assert factory.disclosure_registry.provider_contract_ids == ()
    assert {role: len(opener.calls) for role, opener in openers.items()} == {
        "market_analyst": 1, "fundamental_analyst": 0, "news_announcement_analyst": 1,
        "counter_reviewer": 1, "synthesizer": 0,
    }
    assert budget.state(configuration["model_grant_id"]).used_calls == 3
    journals = records.list_requests(result.run_record.run_id)
    assert len(journals) == 3
    for row in journals:
        start = row["attempts"][0]["start"]
        assert start["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
        assert datetime.fromisoformat(task.created_at) <= datetime.fromisoformat(start["created_at"]) < datetime.fromisoformat(task.expires_at)
        assert "2026-10-27" not in json.dumps(start["wire_body"])
    run = records.get_run(result.run_record.run_id)
    assert run["status"] == RUN_LIMITED_ANALYSIS and run["intent_actions"] == [] and run["result_id"] is None
    roles = {row["role_id"]: row for row in records.list_roles(run["run_id"])}
    assert roles["synthesizer"]["status"] == "BLOCKED"
    for role_id in ("market_analyst", "fundamental_analyst", "news_announcement_analyst"):
        for analysis in roles[role_id]["conclusion"]["analyses"]:
            assert analysis["execution_eligible"] is False
            assert "direction" not in analysis
