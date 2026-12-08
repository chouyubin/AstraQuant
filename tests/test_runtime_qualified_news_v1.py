from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path

import pytest

import test_equity_disclosure_coverage as disclosure_fixtures
import test_paper_team_runtime_v2 as runtime_fixtures
import test_research_team_product as resource_fixtures
import test_research_team_v2_five_roles as team_fixtures
import test_runtime_chain as snapshot_fixtures
import test_team_role_router as router_fixtures
from aq_next.contracts import digest
from aq_next.data.equity_disclosures import (
    REMOTE_MODEL_INPUT,
    REQUIRED_LOCAL_USES,
    EquityDisclosureProviderRegistry,
)
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    build_product_runtime_resources,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import (
    BudgetKind,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.team import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
from aq_next.research.team_factory import PaperTeamRunnerFactory
from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry
from aq_next.runtime import ApplicationRuntimeError


_INSTRUMENT = "CN.SH.600000"
_SYMBOL = "600000.SH"
_CUTOFF = datetime.fromisoformat("2026-09-14T18:00:00+08:00")
_EXPIRY = datetime.fromisoformat("2026-09-15T09:15:00+08:00")
_USES = tuple(sorted((*REQUIRED_LOCAL_USES, REMOTE_MODEL_INPUT)))


def _one_security_snapshot_bytes() -> bytes:
    payload = snapshot_fixtures._snapshot_payload()
    old_id = "CN.SH.600519"
    payload["snapshot_id"] = "controlled-qualified-news-snapshot"
    payload["instruments"] = [{
        "instrument_id": _INSTRUMENT,
        "symbol": _SYMBOL,
        "name": "受控测试证券",
        "exchange": "SSE",
    }]
    for price_key in ("raw", "research_adjusted"):
        rows = payload["prices"][price_key]
        selected = dict(next(row for row in rows if row["instrument_id"] == old_id))
        selected["instrument_id"] = _INSTRUMENT
        payload["prices"][price_key] = [selected]
    payload["financials"] = [
        {**row, "instrument_id": _INSTRUMENT}
        for row in payload["financials"] if row["instrument_id"] == old_id
    ]
    payload["event_responses"] = [
        {**row, "instrument_id": _INSTRUMENT}
        for row in payload["event_responses"] if row["instrument_id"] == old_id
    ]
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class _RuntimeRoleOpener:
    """Return the frozen role schemas via an in-process test transport."""

    def __init__(self):
        self.calls = []

    def __call__(self, request, *, timeout):
        body = json.loads(request.data)
        role_binding = json.loads(body["messages"][1]["content"].split("\n", 1)[0])
        content = team_fixtures._response(role_binding["role_id"], body["messages"], None)
        self.calls.append((request, timeout, role_binding["role_id"]))
        return router_fixtures._Response({
            "model": f"controlled:{body['model']}",
            "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 128, "completion_tokens": 16},
        }, request.full_url)


def _qualified_registry(clock, *, empty=False):
    if empty:
        return EquityDisclosureProviderRegistry(())
    request = disclosure_fixtures._request(_CUTOFF.isoformat())
    revision = disclosure_fixtures._ledger([], complete_through=_CUTOFF.isoformat(), revisions=[])
    base, adapter, repository, _ = disclosure_fixtures._make_registry(
        request=request,
        records=[],
        revision=revision,
        source_as_of="2026-09-14T18:00:30+08:00",
        rights_uses=_USES,
    )
    registration = replace(
        base._contracts[disclosure_fixtures.CONTRACT_ID],
        verify_trusted_clock=lambda reading: (
            type(reading) is ClockReading and reading.origin == "SOURCE_FIXTURE"
        ),
        resolve_request=lambda instrument_id, cutoff: (
            request if instrument_id == request.instrument_id and cutoff == request.knowledge_cutoff else None
        ),
    )
    return EquityDisclosureProviderRegistry((registration,)), adapter, repository


def _install_real_factory(context, disclosure_registry, opener):
    route = router_fixtures._route(
        "controlled-five-role-model",
        endpoint="http://127.0.0.1:9944/v1",
        provider="controlled-runtime-provider",
    )
    route["capacity"]["context_tokens"] = 100_000
    # The original account MODEL grant in this fixture is capped at 64,000
    # request bytes; bind the controlled router exactly to that existing cap.
    route["capacity"]["max_input_bytes"] = 64_000
    routes = [{
        "role_id": role_id,
        "primary": route,
        "fallbacks": [],
    } for role_id in MODEL_ROLE_IDS]
    configuration = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/4",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "team_role_routes": routes,
        "account_id": "runtime-paper",
        "strategy_version": "B-SYNTHETIC@1",
        "model_account_id": "runtime-paper",
        "model_grant_id": "runtime-model@1",
        "model_grant_version": 1,
        "digest": "f" * 64,
    }
    model_config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url=route["endpoint_identity"],
        quick_model=route["requested_model_id"],
        deep_model=route["requested_model_id"],
        protocol=route["protocol"],
        deployment=route["deployment"],
        api_key_ref=route["credential_ref"],
        timeout=route["timeout_seconds"],
        max_retries=0,
        max_output_tokens=route["capacity"]["output_tokens"],
        max_input_bytes=route["capacity"]["max_input_bytes"],
        compatibility_profile="CONTROLLED_TEST",
    )
    client = BudgetedModelClient(
        store=context["budget_store"],
        grant_id="runtime-model@1",
        provider_config=model_config,
        api_key=None,
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"],
        ),
        request_worst_cost=Decimal("1"),
        max_output_tokens=route["capacity"]["output_tokens"],
        timeout_seconds=route["timeout_seconds"],
        max_response_bytes=route["capacity"]["max_response_bytes"],
        opener=opener,
    )
    route_clients = {digest(route): client}
    factory = PaperTeamRunnerFactory(
        profile_dir=context["profile"],
        configuration=configuration,
        record_store=context["store"],
        route_clients=route_clients,
        capacity_registry=TrustedCapacityRegistry((
            CapacityQualification.for_bound_route(route, router_fixtures._counter),
        )),
        clock=context["clock"],
        clock_ready=lambda: True,
        disclosure_registry=disclosure_registry,
    )
    context["runtime"]._team_runner_factory = factory
    return factory, route, client


def _import_snapshot(context):
    # Exercise Runtime's real immutable SnapshotStore import and issuance path.
    return context["runtime"].import_snapshot(
        _one_security_snapshot_bytes(),
        cutoff=_CUTOFF,
        synthetic=True,
    )

def test_product_resources_keep_the_registered_news_source_set_empty(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    profile = tmp_path / "product-profile"
    profile.mkdir()

    def unavailable_clock(**_kwargs):
        raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_NOT_READY")

    monkeypatch.setattr("aq_next.paper_runtime_resources.WindowsNtpClock", unavailable_clock)
    resources = build_product_runtime_resources(
        profile, resource_fixtures._resource_configuration(),
        profile_lease=isolated_profile_lease_factory(profile),
    )
    try:
        assert type(resources.equity_disclosure_registry) is EquityDisclosureProviderRegistry
        assert resources.equity_disclosure_registry.provider_contract_ids == ()
        assert resources.research_team_runner_factory is None
    finally:
        resources.close()


def test_runtime_appends_qualified_sidecar_and_runs_real_team_factory_router_and_original_store(tmp_path):
    context = runtime_fixtures._build_runtime(tmp_path, runtime_fixtures._UNUSED_MODEL_URL)
    try:
        registry, adapter, repository = _qualified_registry(context["clock"])
        opener = _RuntimeRoleOpener()
        factory, route, route_client = _install_real_factory(context, registry, opener)
        snapshot = _import_snapshot(context)

        result = context["runtime"].research_snapshot(
            snapshot,
            task_id="runtime-qualified-news-controlled",
            expires_at=_EXPIRY,
            symbols=(_SYMBOL,),
            mode="PAPER",
        )

        assert result.task.decision_schema_version == 2
        assert result.team_run_id is not None and result.team_binding_hash is not None
        assert factory.record_store is context["store"]
        assert route_client.budget_store is context["budget_store"]
        assert route_client.usage_grant_identity == context["client"].usage_grant_identity
        assert [row[2] for row in opener.calls] == list(MODEL_ROLE_IDS)
        assert len(opener.calls) == len(MODEL_ROLE_IDS)
        assert adapter.calls == 1
        assert context["budget_store"].state("runtime-model@1").used_calls == len(MODEL_ROLE_IDS)
        journals = context["store"].list_requests(result.team_run_id)
        assert len(journals) == len(MODEL_ROLE_IDS)
        assert all(row["result"]["status"] == "SUCCEEDED" for row in journals)
        assert all(row["attempts"][0]["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/2"
                   for row in journals)
        news_entries = [
            row for row in result.task.evidence_refs
            if row.startswith(f"news_announcement:{snapshot.content_hash}:{_INSTRUMENT}:")
        ]
        assert len(news_entries) == 1
        assert result.provenance.evidence_refs == result.task.evidence_refs
        assert repository.reads
    finally:
        context["lease"].close()


def test_empty_registered_source_keeps_formal_runtime_not_ready_without_start_or_transport(tmp_path):
    context = runtime_fixtures._build_runtime(tmp_path, runtime_fixtures._UNUSED_MODEL_URL)
    try:
        registry = EquityDisclosureProviderRegistry(())
        opener = _RuntimeRoleOpener()
        _factory, _route, _route_client = _install_real_factory(context, registry, opener)
        snapshot = _import_snapshot(context)

        with pytest.raises(ApplicationRuntimeError) as exc:
            context["runtime"].research_snapshot(
                snapshot,
                task_id="runtime-news-source-empty",
                expires_at=_EXPIRY,
                symbols=(_SYMBOL,),
                mode="PAPER",
            )

        assert exc.value.code == "PAPER_NEWS_NOT_READY"
        assert context["store"].list_bindings() == ()
        assert context["store"].list_requests("RUN-runtime-news-source-empty") == ()
        assert context["budget_store"].state("runtime-model@1").used_calls == 0
        assert opener.calls == []
    finally:
        context["lease"].close()

