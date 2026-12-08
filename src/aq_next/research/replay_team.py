"""Bind the original five-role resources to one isolated historical replay.

The host's existing model owner issues clients and usage grants. This module
does not load credentials, issue grants, fetch evidence, or run a second team.
Replay time binds tasks and their records; credential and usage-policy checks
remain on the original clients and are never backdated.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from typing import Any, Callable, Mapping

from aq_next.contracts import digest
from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetKind, BudgetedModelClient, BudgetedProviderError, BudgetStore
from aq_next.research.team import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
from aq_next.research.team_factory import PaperTeamRunnerFactory, _canonical_json_snapshot
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import TrustedCapacityRegistry
from aq_next.research.team_runtime import require_profile_team_store


class ReplayTeamResourcesError(ValueError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class ReplayTeamResources:
    """Original objects consumed by open_assembled_paper_application."""

    budget_client: BudgetedModelClient
    team_runner_factory: PaperTeamRunnerFactory
    team_record_store: TeamRecordStore
    research_team_readiness: str
    resource_closers: tuple[Callable[[], Any], ...] = ()


def replay_team_configuration_fields(
    *, account_id: str, source_configuration: Mapping[str, Any],
    minute_bar_source_provider_contract_ids: tuple[str, ...] | list[str],
) -> dict[str, Any]:
    """Prepare only public role fields for the original child config save.

    This validates stored shape, not current settings or source permission.
    The original save/issue owner must still perform all current-binding
    checks, and the caller supplies its actual selected source contract IDs.
    Parent account, grant, policy and configuration identities are not copied.
    """
    from aq_next.paper_account_config import _normalize_config4_team_routes

    if (type(account_id) is not str or not account_id
            or not isinstance(source_configuration, Mapping)
            or source_configuration.get("research_team_role_spec_version") != ROLE_SPEC_VERSION):
        raise ReplayTeamResourcesError("REPLAY_TEAM_CONFIGURATION_INVALID")
    sources = minute_bar_source_provider_contract_ids
    if (type(sources) not in (tuple, list)
            or any(type(value) is not str or not value for value in sources)
            or len(set(sources)) != len(sources)):
        raise ReplayTeamResourcesError("REPLAY_TEAM_SOURCE_BINDING_INVALID")
    grant_id = "paper-model-grant-" + hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:24]
    try:
        routes = _normalize_config4_team_routes(
            source_configuration.get("team_role_routes"), account_id=account_id, grant_id=grant_id,
        )
        model, provider = source_configuration["model_name"], source_configuration["model_provider_id"]
        if not any(route["requested_model_id"] == model and route["provider_id"] == provider
                   for row in routes for route in (row["primary"], *row["fallbacks"])):
            raise ValueError("base model is not one of the configured routes")
        fields = {
            "research_team_role_spec_version": ROLE_SPEC_VERSION,
            "team_role_routes": routes,
            "minute_bar_source_provider_contract_ids": list(sources),
            "model_name": model, "model_provider_id": provider,
        }
        return _canonical_json_snapshot(fields)[0]
    except Exception as exc:
        raise ReplayTeamResourcesError("REPLAY_TEAM_CONFIGURATION_INVALID") from exc


def bind_replay_team_resources(
    *, profile_dir: Path, profile_lease: ProfileLease, backtest_id: str,
    configuration: Mapping[str, Any], replay_clock: Callable[[], ClockReading],
    budget_client: BudgetedModelClient, team_runner_factory: PaperTeamRunnerFactory,
    team_record_store: TeamRecordStore, research_team_readiness: str,
    resource_closers: tuple[Callable[[], Any], ...] = (),
) -> ReplayTeamResources:
    """Accept only the host-issued resources for this child profile and clock.

    No current disclosure registry is inherited. An empty original registry
    issues only missing-source evidence so the original per-task limited path
    can record gaps; a factory is not evidence that five roles completed.
    The constructing owner retains cleanup responsibility on validation
    failure. On success the replay driver owns the supplied original closers.
    """
    if (type(profile_lease) is not ProfileLease or type(backtest_id) is not str
            or not backtest_id or any(char in backtest_id for char in "/\\:")
            or not callable(replay_clock)):
        raise ReplayTeamResourcesError("REPLAY_TEAM_CONTEXT_INVALID")
    try:
        profile_lease.assert_owner()
        profile = Path(profile_dir).resolve(strict=True)
        if profile != profile_lease.profile_root.resolve(strict=True):
            raise ValueError("child profile does not belong to this lease")
        reading = replay_clock()
        if (type(reading) is not ClockReading or reading.origin != "REPLAY_BACKTEST_CLOCK"
                or reading.lower.tzinfo is None or reading.upper.tzinfo is None
                or reading.lower > reading.upper):
            raise ValueError("replay clock must supply its original bounded logical time")
    except Exception as exc:
        raise ReplayTeamResourcesError("REPLAY_TEAM_CONTEXT_INVALID") from exc
    if (type(budget_client) is not BudgetedModelClient
            or type(team_runner_factory) is not PaperTeamRunnerFactory
            or type(team_record_store) is not TeamRecordStore
            or type(research_team_readiness) is not str or not research_team_readiness
            or type(resource_closers) is not tuple or not all(callable(closer) for closer in resource_closers)):
        raise ReplayTeamResourcesError("REPLAY_TEAM_RESOURCES_NOT_READY")
    factory = team_runner_factory
    try:
        snapshot, _encoded = _canonical_json_snapshot(configuration)
        account_id = snapshot["account_id"]
        grant_id = "paper-model-grant-" + hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:24]
        if (snapshot.get("schema") not in {"AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5", "AQN-PAPER-ACCOUNT-CONFIG/6"}
                or snapshot.get("research_team_role_spec_version") != ROLE_SPEC_VERSION
                or snapshot.get("model_account_id") != account_id
                or snapshot.get("model_grant_id") != grant_id
                or type(snapshot.get("model_grant_version")) is not int or snapshot["model_grant_version"] != 1
                or json.loads(factory._configuration_json) != snapshot
                or Path(factory._profile_dir).resolve(strict=True) != profile
                or factory.record_store is not team_record_store
                or require_profile_team_store(team_record_store, str(profile)) is not team_record_store
                or team_record_store._profile_lease is not profile_lease
                or factory._clock is not replay_clock or factory._clock_ready() is not True
                or type(factory._capacity_registry) is not TrustedCapacityRegistry):
            raise ValueError("factory must retain the exact child configuration and resources")
        if factory.disclosure_registry is not None:
            raise ReplayTeamResourcesError("REPLAY_TEAM_CURRENT_DISCLOSURE_SOURCE_FORBIDDEN")
        rows = snapshot["team_role_routes"]
        if type(rows) is not list or [row["role_id"] for row in rows] != list(MODEL_ROLE_IDS):
            raise ValueError("the original five roles are required")
        routes = {digest(route): route for row in rows for route in (row["primary"], *row["fallbacks"])}
        clients = factory._route_clients
        store = budget_client.budget_store
        if (type(store) is not BudgetStore or store._profile_lease is not profile_lease
                or store.path.resolve(strict=True) != profile / "model-budget.sqlite3"
                or set(clients) != set(routes) or not any(client is budget_client for client in clients.values())
                or budget_client.model_id != snapshot["model_name"]
                or budget_client.provider_id != snapshot["model_provider_id"]):
            raise ValueError("model and role usage must belong to this child")
        expected_grant = (grant_id, 1, account_id, BudgetKind.MODEL)
        for route_digest, client in clients.items():
            route = routes[route_digest]
            if (type(client) is not BudgetedModelClient or client.budget_store is not store
                    or client.usage_grant_identity != expected_grant
                    or client.model_id != route["requested_model_id"] or client.provider_id != route["provider_id"]):
                raise ValueError("role client differs from its original route or grant")
            # This is the original current policy check, not replay-clock time.
            client.assert_usage_grant_active()
    except (ReplayTeamResourcesError, BudgetedProviderError):
        raise
    except Exception as exc:
        raise ReplayTeamResourcesError("REPLAY_TEAM_RESOURCE_BINDING_INVALID") from exc
    # Runtime requires the original registry's formal missing-source evidence
    # even when no historical NEWS source exists. None would stop before that
    # path; an empty registry cannot fetch data or qualify positive coverage.
    missing_sources = EquityDisclosureProviderRegistry((), profile_lease=profile_lease)
    replay_factory = PaperTeamRunnerFactory(
        profile_dir=profile, configuration=snapshot, record_store=team_record_store,
        route_clients=clients, capacity_registry=factory._capacity_registry,
        clock=replay_clock, clock_ready=factory._clock_ready,
        disclosure_registry=missing_sources,
    )
    return ReplayTeamResources(
        budget_client, replay_factory, team_record_store, research_team_readiness, resource_closers,
    )


__all__ = [
    "ReplayTeamResources", "ReplayTeamResourcesError", "replay_team_configuration_fields",
    "bind_replay_team_resources",
]
