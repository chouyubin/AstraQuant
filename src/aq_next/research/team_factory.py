"""Resource-owned per-task constructor for the configured Paper team @2 path."""

from __future__ import annotations

import json
import math
import re
from dataclasses import replace
from datetime import datetime
from threading import RLock
from types import MappingProxyType
from typing import Any, Callable, Mapping

from aq_next.contracts import digest
from aq_next.data.equity_disclosures import (
    DISCLOSURE_RESOLUTION_SCHEMA,
    REMOTE_MODEL_INPUT,
    REQUIRED_LOCAL_USES,
    DisclosureCoverageError,
    DisclosureCoverageRequest,
    DisclosureCoverageResolution,
    EquityDisclosureProviderRegistry,
    QualifiedDisclosureCoverage,
)
from aq_next.data.snapshots import Snapshot
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import (
    BudgetKind,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
)
from aq_next.research.decision_pipeline import ResearchTask, research_task_payload
from aq_next.research.team import (
    MARKET_PAPER_STRATEGY,
    MODEL_ROLE_IDS,
    ROLE_SPEC_VERSION,
    model_roles_for_strategy,
    role_dependencies_for_strategy,
    ResearchTeamRunner,
    _build_current_vintage_synthesis_wire,
    required_evidence_unavailable,
    research_team_v2_role_digests,
)
from aq_next.research.team_binding import BINDING_SCHEMA_ID
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_runtime import (
    PaperTeamRunContext,
    expected_team_run_id,
    require_profile_team_store,
)
from aq_next.research.team_router import TrustedCapacityRegistry, TrustedTeamRoleRouter

_MODEL_FALLBACK_STATUS_SCHEMA = "AQN-PAPER-MODEL-FALLBACK-STATUS/1"


class PaperTeamFactoryError(RuntimeError):
    """A stable failure before task-bound role routing is constructed."""

    def __init__(self, code: str) -> None:
        # Only machine codes cross the Runtime boundary. Source-owner errors
        # may contain paths or provider details in their ordinary error text.
        self.code = code if (type(code) is str and len(code) <= 160
                             and re.fullmatch(r"[A-Z][A-Z0-9_]*", code)) else "TEAM_FACTORY_BINDING_INVALID"
        super().__init__(self.code)


def _canonical_json_snapshot(value: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    """Return a detached JSON tree and immutable canonical bytes as text."""

    def validate(item: Any) -> None:
        if item is None or type(item) in (str, bool, int):
            return
        if type(item) is float:
            if not math.isfinite(item):
                raise ValueError("non-finite configuration number")
            return
        if type(item) is list:
            for child in item:
                validate(child)
            return
        if type(item) is dict:
            if any(type(key) is not str for key in item):
                raise ValueError("configuration keys must be strings")
            for child in item.values():
                validate(child)
            return
        raise TypeError("configuration must contain JSON values only")

    source = dict(value)
    validate(source)
    encoded = json.dumps(
        source, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    )
    detached = json.loads(encoded)
    if type(detached) is not dict or detached != source:
        raise ValueError("configuration JSON round trip changed its value")
    return detached, encoded


class PaperTeamRunnerFactory:
    """Build one binding and router over the existing account resources."""

    def __init__(
        self,
        *,
        profile_dir,
        configuration: Mapping[str, Any],
        record_store: TeamRecordStore,
        route_clients: Mapping[str, Any],
        capacity_registry: TrustedCapacityRegistry,
        clock: Callable[[], ClockReading],
        clock_ready: Callable[[], bool],
        disclosure_registry: EquityDisclosureProviderRegistry | None = None,
        personal_research_dispatch_guard: Callable[[Mapping[str, Any]], str | None] | None = None,
        record_model_response_clock: Callable[[float], ClockReading] | None = None,
    ) -> None:
        if personal_research_dispatch_guard is not None and not callable(personal_research_dispatch_guard):
            raise PaperTeamFactoryError("PERSONAL_RESEARCH_GUARD_INVALID")
        self._personal_research_dispatch_guard = personal_research_dispatch_guard
        if record_model_response_clock is not None and not callable(record_model_response_clock):
            raise PaperTeamFactoryError("TRUSTED_CLOCK_NOT_READY")
        self._record_model_response_clock = record_model_response_clock
        if not isinstance(configuration, Mapping):
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID")
        try:
            configuration_snapshot, configuration_json = _canonical_json_snapshot(configuration)
        except Exception as exc:  # noqa: BLE001 - fail before creating a router
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from exc
        schema = configuration_snapshot.get("schema")
        if (
            schema not in {
                "AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5",
                "AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7",
            }
            or configuration_snapshot.get("research_team_role_spec_version") != ROLE_SPEC_VERSION
        ):
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID")
        if schema == "AQN-PAPER-ACCOUNT-CONFIG/5":
            try:
                from aq_next.paper_account_config import validate_execution_bundle

                validate_execution_bundle(
                    configuration_snapshot["execution_bundle"],
                    policy_id=str(configuration_snapshot["policy_id"]),
                    policy_digest=str(configuration_snapshot["policy_digest"]),
                    symbols=configuration_snapshot["symbols"],
                    schedule=configuration_snapshot["schedule"],
                    selected_source_ids=configuration_snapshot[
                        "minute_bar_source_provider_contract_ids"
                    ],
                    risk={
                        key: configuration_snapshot[key]
                        for key in ("max_position_lots", "max_cash_fraction")
                        if key in configuration_snapshot
                    },
                    simulation_closeout_policy_id=configuration_snapshot.get(
                        "simulation_closeout_policy_id"
                    ),
                )
            except Exception as exc:  # noqa: BLE001 - factory does not repair config
                raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from exc
        if schema == "AQN-PAPER-ACCOUNT-CONFIG/6":
            try:
                from aq_next.paper_account_config import (
                    _canonical,
                    _parse_body,
                    validate_execution_bundle_v2,
                    validate_phase_execution_binding,
                )

                exact_body = _parse_body(
                    (_canonical(configuration_snapshot) + "\n").encode("utf-8")
                )
                if exact_body != configuration_snapshot:
                    raise ValueError("body differs after validation")
                policy_manifest = configuration_snapshot["execution_bundle"]["policy_manifest"]
                selected_source_ids = configuration_snapshot[
                    "minute_bar_source_provider_contract_ids"
                ]
                risk = {
                    key: configuration_snapshot[key]
                    for key in ("max_position_lots", "max_cash_fraction")
                    if key in configuration_snapshot
                }
                validate_execution_bundle_v2(
                    configuration_snapshot["execution_bundle"],
                    policy_id=str(configuration_snapshot["policy_id"]),
                    policy_digest=str(configuration_snapshot["policy_digest"]),
                    symbols=configuration_snapshot["symbols"],
                    schedule=configuration_snapshot["schedule"],
                    selected_source_ids=selected_source_ids,
                    risk=risk,
                    simulation_closeout_policy_id=configuration_snapshot.get(
                        "simulation_closeout_policy_id"
                    ),
                )
                validate_phase_execution_binding(
                    configuration_snapshot["phase_execution_binding"],
                    policy_manifest=policy_manifest,
                    policy_digest=str(configuration_snapshot["policy_digest"]),
                    selected_source_ids=selected_source_ids,
                )
            except Exception as exc:  # noqa: BLE001 - reject before router construction
                raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from exc
        if schema == "AQN-PAPER-ACCOUNT-CONFIG/7":
            try:
                from aq_next.paper_account_config import _canonical, _parse_body
                from aq_next.paper_daily_execution_bundle import (
                    validate_daily_execution_bundle,
                )

                exact_body = _parse_body(
                    (_canonical(configuration_snapshot) + "\n").encode("utf-8")
                )
                if exact_body != configuration_snapshot:
                    raise ValueError("body differs after validation")
                selected_source_ids = configuration_snapshot[
                    "daily_bar_source_provider_contract_ids"
                ]
                risk = {
                    key: configuration_snapshot[key]
                    for key in (
                        "max_position_lots", "max_cash_fraction",
                        "minimum_listing_calendar_months",
                    )
                    if key in configuration_snapshot
                }
                validated_bundle = validate_daily_execution_bundle(
                    configuration_snapshot["daily_execution_bundle"],
                    policy_id=str(configuration_snapshot["policy_id"]),
                    policy_digest=str(configuration_snapshot["policy_digest"]),
                    symbols=configuration_snapshot["symbols"],
                    schedule=configuration_snapshot["schedule"],
                    selected_source_ids=selected_source_ids,
                    risk=risk,
                )
                if validated_bundle != configuration_snapshot["daily_execution_bundle"]:
                    raise ValueError("daily execution bundle differs after validation")
            except Exception as exc:  # noqa: BLE001 - reject before router construction
                raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from exc
        self._profile_dir = profile_dir
        # Keep no caller-owned (or mutable internal) object graph. Each task
        # gets a fresh tree decoded from this immutable canonical snapshot.
        self._configuration_json = configuration_json
        try:
            self._record_store = require_profile_team_store(record_store, str(profile_dir))
        except Exception as exc:
            raise PaperTeamFactoryError("TEAM_FACTORY_STORE_INVALID") from exc
        if not isinstance(route_clients, Mapping) or not isinstance(capacity_registry, TrustedCapacityRegistry):
            raise PaperTeamFactoryError("TEAM_FACTORY_ROUTE_CAPABILITY_INVALID")
        if not callable(clock) or not callable(clock_ready):
            raise PaperTeamFactoryError("TEAM_FACTORY_CLOCK_INVALID")
        if (disclosure_registry is not None
                and type(disclosure_registry) is not EquityDisclosureProviderRegistry):
            raise PaperTeamFactoryError("TEAM_FACTORY_DISCLOSURE_REGISTRY_INVALID")
        self._route_clients = MappingProxyType(dict(route_clients))
        self._capacity_registry = capacity_registry
        self._clock = clock
        self._clock_ready = clock_ready
        self._disclosure_registry = disclosure_registry
        self._model_fallback_lock = RLock()
        self._model_fallback_pending: tuple[PaperTeamRunnerFactory, Any] | None = None
        self._model_fallback_factory_builder = None
        self._model_fallback_queue_target = self
        self._model_fallback_last_status = None
        self._news_followup_lock = RLock()
        self._news_followup_state = None

    @property
    def record_store(self) -> TeamRecordStore:
        return self._record_store

    @property
    def disclosure_registry(self) -> EquityDisclosureProviderRegistry | None:
        return self._disclosure_registry

    def resolve_disclosure_coverage(
        self,
        snapshot: Snapshot,
        instrument_ids: tuple[str, ...],
        *,
        required_uses: tuple[str, ...],
    ) -> dict[str, QualifiedDisclosureCoverage]:
        """Fetch and revalidate one source-issued NEWS view per task security."""
        registry = self._disclosure_registry
        if type(registry) is not EquityDisclosureProviderRegistry or not registry.provider_contract_ids:
            raise PaperTeamFactoryError("PAPER_NEWS_SOURCE_NOT_READY")
        if type(snapshot) is not Snapshot or type(instrument_ids) is not tuple or not instrument_ids:
            raise PaperTeamFactoryError("TEAM_FACTORY_DISCLOSURE_SCOPE_INVALID")
        if len(set(instrument_ids)) != len(instrument_ids):
            raise PaperTeamFactoryError("TEAM_FACTORY_DISCLOSURE_SCOPE_INVALID")
        if self._clock_ready() is not True:
            raise PaperTeamFactoryError("PAPER_NEWS_TRUSTED_CLOCK_NOT_READY")
        cutoff = snapshot.knowledge_cutoff.isoformat()
        effective_uses = self._effective_disclosure_uses(required_uses)
        results: dict[str, QualifiedDisclosureCoverage] = {}
        for instrument_id in instrument_ids:
            try:
                provider_id, request = registry.resolve_request(instrument_id, cutoff)
                if (type(request) is not DisclosureCoverageRequest
                        or request.instrument_id != instrument_id):
                    raise PaperTeamFactoryError("DISCLOSURE_SCOPE_MISMATCH")
                self._check_disclosure_window(
                    snapshot.knowledge_cutoff, request_cutoff=request.knowledge_cutoff,
                    start_at=request.start_at, end_at=request.end_at,
                )
                raw = registry.issue_coverage(provider_id, request, source_clock=self._clock)
                qualified = registry.validate_coverage(
                    raw,
                    instrument_id=instrument_id,
                    knowledge_cutoff=cutoff,
                    required_uses=effective_uses,
                )
                results[instrument_id] = QualifiedDisclosureCoverage(
                    qualified.canonical_json(), qualified.status, qualified.result_digest,
                )
            except DisclosureCoverageError as exc:
                raise PaperTeamFactoryError(exc.code) from None
        return dict(results)

    def resolve_disclosure_resolutions(
        self, snapshot: Snapshot, instrument_ids: tuple[str, ...], *,
        required_uses: tuple[str, ...],
    ) -> dict[str, DisclosureCoverageResolution]:
        """Resolve NEWS independently; a gap never masquerades as NO_EVENT."""
        if (type(snapshot) is not Snapshot or type(instrument_ids) is not tuple
                or not instrument_ids or len(set(instrument_ids)) != len(instrument_ids)):
            raise PaperTeamFactoryError("TEAM_FACTORY_DISCLOSURE_SCOPE_INVALID")
        uses = self._effective_disclosure_uses(required_uses)
        cutoff = snapshot.knowledge_cutoff.isoformat()
        registry = self._disclosure_registry
        results = {}
        for instrument_id in instrument_ids:
            code = None
            provider_id = None
            status = "SOURCE_UNAVAILABLE"
            if self._clock_ready() is not True:
                code = "PAPER_NEWS_TRUSTED_CLOCK_NOT_READY"
            elif type(registry) is not EquityDisclosureProviderRegistry:
                code, status = "PAPER_NEWS_SOURCE_NOT_READY", "SOURCE_NOT_CONFIGURED"
            else:
                resolution = registry.resolve_coverage_result(
                    instrument_id, cutoff, source_clock=self._clock, required_uses=uses,
                )
                provider_id = resolution.provider_contract_id
                if resolution.coverage is not None:
                    # Check the exact query bound to the validated source receipts.
                    # A later resolver call could return a different query.
                    coverage = resolution.coverage.as_dict()
                    query = coverage["query"]
                    try:
                        self._check_disclosure_window(
                            snapshot.knowledge_cutoff, request_cutoff=coverage["knowledge_cutoff"],
                            start_at=query["start_at"], end_at=query["end_at"],
                        )
                    except PaperTeamFactoryError as exc:
                        code = exc.code
                        status = "COVERAGE_GAP"
                if code is None:
                    results[instrument_id] = resolution
                    continue
            results[instrument_id] = DisclosureCoverageResolution(
                schema_id=DISCLOSURE_RESOLUTION_SCHEMA, status=status,
                instrument_id=instrument_id, knowledge_cutoff=cutoff,
                provider_contract_id=provider_id, coverage=None, error_code=code,
                limitations=("NEWS coverage is unavailable or incomplete; limited analysis only.",),
            )
        return results

    def run_news_followup(
        self, *, instrument_ids: tuple[str, ...], profile_lease,
        previous_state: Mapping[str, Any] | None = None,
        assert_current: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        """Poll disclosed news without constructing any Paper execution capability."""
        from aq_next.research.news_followup import run_news_followup

        if self._record_store._profile_lease is not profile_lease:
            raise PaperTeamFactoryError("TEAM_NEWS_FOLLOWUP_LEASE_MISMATCH")
        profile_lease.assert_owner()
        if not self._news_followup_lock.acquire(blocking=False):
            raise PaperTeamFactoryError("TEAM_NEWS_FOLLOWUP_BUSY")
        try:
            result = run_news_followup(
                instrument_ids=instrument_ids,
                configuration=json.loads(self._configuration_json),
                registry=self._disclosure_registry,
                route_clients=self._route_clients,
                capacity_registry=self._capacity_registry,
                clock=self._clock, clock_ready=self._clock_ready,
                record_store=self._record_store, profile_lease=profile_lease,
                assert_current=assert_current,
                previous_state=(previous_state if previous_state is not None
                                else self._news_followup_state),
            )
            self._news_followup_state = json.loads(json.dumps(result["observation_state"]))
            return result
        finally:
            self._news_followup_lock.release()

    def prepare_observation_only(
        self, *, profile_lease, trusted_runtime_identity: Mapping[str, str],
        model_grant_identity: tuple[str, int, Any, BudgetKind],
        model_budget_store, analysis_only: bool = False,
    ):
        """Prepare the five configured MODEL routes without a Team binding.

        This purpose-specific path has no NEWS/PIT qualification input and
        cannot produce a Paper execution capability. It still uses the
        immutable CONFIG6 role routes, original MODEL grant clients, capacity
        authority, trusted clock, original TeamRecordStore and exact Lease.
        ``analysis_only`` selects the dispatcher's existing bounded mode;
        it neither issues nor upgrades token-counter or Paper qualification.
        """
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.research.observation import ObservationModelDispatcher

        try:
            configuration = json.loads(self._configuration_json)
        except Exception:
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from None
        daily = type(configuration) is dict and configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7"
        if daily and not analysis_only:
            # Only the bounded analysis mode may borrow the observation path
            # before the account is fully ready; nothing else may.
            raise PaperTeamFactoryError("DAILY_OBSERVATION_VERIFIED_LOCAL_MODEL_REQUIRED")
        if daily and (not self._route_clients or any(
                type(client) is not BudgetedModelClient
                for client in self._route_clients.values())):
            # A user-configured cloud endpoint is as admissible as a loopback
            # runtime here: the personal research policy stopped demanding a
            # local Qwen server, and the team path already records a non-local
            # client as REMOTE_MODEL_INPUT instead of refusing it.  What stays
            # refused is a client this factory cannot prove against the
            # immutable CONFIG/7 routes at all.
            raise PaperTeamFactoryError("TEAM_FACTORY_ROUTE_CAPABILITY_INVALID")
        if (
            type(analysis_only) is not bool
            or type(configuration) is not dict
            or (not daily and configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6")
            or type(profile_lease) is not ProfileLease
            or not isinstance(trusted_runtime_identity, Mapping)
            or type(self._record_store) is not TeamRecordStore
            or self._record_store._profile_lease is not profile_lease
            or trusted_runtime_identity.get("account_id") != configuration.get("model_account_id")
            or any(
                type(trusted_runtime_identity.get(key)) is not str
                or not trusted_runtime_identity.get(key)
                for key in ("profile_id", "account_profile_binding_id")
            )
        ):
            raise PaperTeamFactoryError("TEAM_OBSERVATION_BINDING_INVALID")
        try:
            profile_lease.assert_owner()
            grant_id, grant_version, grant_account, grant_kind = model_grant_identity
        except Exception:
            raise PaperTeamFactoryError("TEAM_FACTORY_GRANT_INVALID") from None
        if (
            grant_id != configuration.get("model_grant_id")
            or grant_version != configuration.get("model_grant_version")
            or grant_account != configuration.get("model_account_id")
            or grant_kind is not BudgetKind.MODEL
        ):
            raise PaperTeamFactoryError("TEAM_FACTORY_GRANT_BINDING_MISMATCH")
        if self._clock_ready() is not True:
            raise PaperTeamFactoryError("TRUSTED_CLOCK_NOT_READY")
        try:
            reading = self._clock()
        except Exception:
            raise PaperTeamFactoryError("TRUSTED_CLOCK_NOT_READY") from None
        if type(reading) is not ClockReading:
            raise PaperTeamFactoryError("TRUSTED_CLOCK_READING_INVALID")

        role_rows = configuration.get("team_role_routes")
        if type(role_rows) is not list:
            raise PaperTeamFactoryError("TEAM_FACTORY_ROUTE_CAPABILITY_INVALID")
        role_by_id = {row.get("role_id"): row for row in role_rows if type(row) is dict}
        if set(role_by_id) != set(MODEL_ROLE_IDS) or len(role_rows) != len(MODEL_ROLE_IDS):
            raise PaperTeamFactoryError("TEAM_FACTORY_ROUTE_CAPABILITY_INVALID")
        route_by_role = {}
        expected_route_digests = set()
        for role_id in MODEL_ROLE_IDS:
            row = role_by_id[role_id]
            primary = row.get("primary")
            fallbacks = row.get("fallbacks")
            if type(primary) is not dict or type(fallbacks) is not list or any(
                type(item) is not dict for item in fallbacks
            ):
                raise PaperTeamFactoryError("TEAM_FACTORY_ROUTE_CAPABILITY_INVALID")
            routes = (primary, *fallbacks)
            route_by_role[role_id] = routes
            expected_route_digests.update(digest(route) for route in routes)
        if set(self._route_clients) != expected_route_digests:
            raise PaperTeamFactoryError("ROLE_CLIENT_SET_MISMATCH")
        return ObservationModelDispatcher(
            role_routes=route_by_role,
            route_clients=self._route_clients,
            capacity_registry=self._capacity_registry,
            observation_only=analysis_only,
            record_store=self._record_store,
            profile_lease=profile_lease,
            model_grant_identity=model_grant_identity,
            model_budget_store=model_budget_store,
            configuration_digest=configuration.get("digest"),
            clock=self._clock,
            clock_ready=self._clock_ready,
        )

    def _effective_disclosure_uses(self, caller_uses: tuple[str, ...]) -> tuple[str, ...]:
        if (type(caller_uses) not in {tuple, list}
                or any(type(use) is not str or not use for use in caller_uses)
                or len(set(caller_uses)) != len(caller_uses)):
            raise PaperTeamFactoryError("TEAM_FACTORY_DISCLOSURE_USES_INVALID")
        uses = set(REQUIRED_LOCAL_USES).union(caller_uses)
        try:
            configuration = json.loads(self._configuration_json)
        except Exception as exc:
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from exc
        for role in configuration.get("team_role_routes", ()):
            for route in (role.get("primary"), *role.get("fallbacks", ())):
                if not isinstance(route, Mapping):
                    uses.add(REMOTE_MODEL_INPUT)
                    continue
                client = self._route_clients.get(digest(route))
                location = getattr(client, "model_location", None)
                origin = getattr(client, "evidence_origin", None)
                if self._personal_research_dispatch_guard is not None:
                    # D041 admits any user-configured destination: a local
                    # runtime or a vendor cloud API.  The guard still proves the
                    # exact bound route; what the use set records is whether the
                    # evidence actually leaves this machine, which is why a
                    # non-local client now adds REMOTE_MODEL_INPUT instead of
                    # being refused.
                    from aq_next.providers.configured_model import public_connection_digest

                    try:
                        if type(client) is not BudgetedModelClient:
                            raise ValueError()
                        identity = {
                            "provider_id": client.provider_id, "endpoint_identity": client.endpoint_identity,
                            "protocol": client.protocol, "deployment": client.deployment,
                            "requested_model_id": client.model_id,
                            "public_connection_digest": public_connection_digest(
                                provider_id=client.provider_id, endpoint=client.endpoint_identity,
                                protocol=client.protocol, deployment=client.deployment,
                                credential_ref=client.credential_ref,
                            ),
                        }
                        if any(identity[key] != route[key] for key in identity):
                            raise ValueError()
                        code = self._personal_research_dispatch_guard(MappingProxyType({
                            "account_id": configuration["account_id"], "configuration_digest": configuration["digest"],
                            "binding_hash": None, "request_id": None, "role_id": role["role_id"],
                            "route_digest": digest(route), "phase": "PREFLIGHT", **identity,
                        }))
                        if code is not None:
                            raise ValueError()
                        if location is not ModelLocation.LOCAL:
                            uses.add(REMOTE_MODEL_INPUT)
                    except Exception:
                        uses.add(REMOTE_MODEL_INPUT)
                    continue
                if (type(client) is not BudgetedModelClient
                        or location is not ModelLocation.LOCAL
                        or origin is not EvidenceOrigin.VERIFIED_LOCAL_PROCESS):
                    uses.add(REMOTE_MODEL_INPUT)
        return tuple(sorted(uses))

    @staticmethod
    def _check_disclosure_window(
        knowledge_cutoff: datetime, *, request_cutoff: str, start_at: str, end_at: str,
    ) -> None:
        """NEWS uses its source query interval, not the snapshot's price history."""
        try:
            query_cutoff = datetime.fromisoformat(request_cutoff)
            start = datetime.fromisoformat(start_at)
            end = datetime.fromisoformat(end_at)
        except (TypeError, ValueError):
            raise PaperTeamFactoryError("DISCLOSURE_QUERY_WINDOW_INVALID") from None
        if (query_cutoff.tzinfo is None or start.tzinfo is None or end.tzinfo is None
                or query_cutoff != knowledge_cutoff or end != knowledge_cutoff or start >= end):
            raise PaperTeamFactoryError("DISCLOSURE_RESEARCH_RANGE_UNPROVEN")

    def prepare(
        self,
        task: ResearchTask,
        evidence: dict,
        evidence_refs: tuple[str, ...],
        *,
        trusted_runtime_identity: Mapping[str, str],
        model_grant_identity: tuple[str, int, Any, BudgetKind],
        personal_research_context: Any | None = None,
        preset_activation_binding: Mapping[str, Any] | None = None,
        current_vintage_guard: Callable[[], None] | None = None,
    ) -> PaperTeamRunContext:
        market_paper = type(task) is ResearchTask and task.strategy_version == MARKET_PAPER_STRATEGY
        if current_vintage_guard is not None:
            if (not callable(current_vintage_guard) or personal_research_context is not None
                    or preset_activation_binding is not None or self._personal_research_dispatch_guard is None):
                raise PaperTeamFactoryError("CURRENT_VINTAGE_ROUTE_NOT_READY")
            current_vintage_guard()
        if personal_research_context is not None:
            from aq_next._paper_model_qualification import require_personal_research_task_permit

            require_personal_research_task_permit(
                personal_research_context, task=task, evidence=evidence,
                evidence_refs=evidence_refs, factory=self,
            )
        pending_fallback = (
            self._take_pending_model_fallback() if current_vintage_guard is None and not market_paper else None
        )
        if pending_fallback is not None:
            expanded_factory, owner = pending_fallback
            try:
                context = expanded_factory.prepare(
                    task, evidence, evidence_refs,
                    trusted_runtime_identity=trusted_runtime_identity,
                    model_grant_identity=model_grant_identity,
                    **({"preset_activation_binding": preset_activation_binding}
                       if preset_activation_binding is not None else {}),
                    **({"personal_research_context": personal_research_context}
                       if personal_research_context is not None else {}),
                )
                self._set_model_fallback_status(
                    "BOUND_TO_TASK", "MODEL_FALLBACK_BOUND_TO_TASK",
                )
                return replace(context, cleanup_owner=owner)
            except Exception:
                self._set_model_fallback_status(
                    "UNAVAILABLE", "MODEL_FALLBACK_PREPARE_FAILED",
                )
                try:
                    owner.revoke_all()
                except Exception:
                    pass
                raise
        try:
            configuration = json.loads(self._configuration_json)
        except Exception as exc:  # noqa: BLE001 - stable failure on corrupt snapshot
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID") from exc
        if type(configuration) is not dict:
            raise PaperTeamFactoryError("TEAM_FACTORY_CONFIGURATION_INVALID")
        if self._clock_ready() is not True:
            raise PaperTeamFactoryError("TRUSTED_CLOCK_NOT_READY")
        try:
            reading = self._clock()
        except Exception as exc:
            raise PaperTeamFactoryError("TRUSTED_CLOCK_NOT_READY") from exc
        if type(reading) is not ClockReading:
            raise PaperTeamFactoryError("TRUSTED_CLOCK_READING_INVALID")
        if type(task) is not ResearchTask or task.decision_schema_version != 2:
            raise PaperTeamFactoryError("TEAM_FACTORY_TASK_INVALID")
        if market_paper and (configuration.get("strategy_version") != task.strategy_version
                             or personal_research_context is not None or current_vintage_guard is not None):
            raise PaperTeamFactoryError("TEAM_FACTORY_IDENTITY_MISMATCH")
        if not isinstance(evidence, dict) or not isinstance(trusted_runtime_identity, Mapping):
            raise PaperTeamFactoryError("TEAM_FACTORY_INPUT_INVALID")
        if configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7" and (
            trusted_runtime_identity.get("account_id") != configuration.get("account_id")
            or configuration.get("model_account_id") != configuration.get("account_id")
            or task.strategy_version != configuration.get("strategy_version")
        ):
            raise PaperTeamFactoryError("TEAM_FACTORY_IDENTITY_MISMATCH")
        try:
            grant_id, grant_version, grant_account, grant_kind = model_grant_identity
        except Exception as exc:
            raise PaperTeamFactoryError("TEAM_FACTORY_GRANT_INVALID") from exc
        if (
            grant_id != configuration["model_grant_id"]
            or grant_version != configuration["model_grant_version"]
            or grant_account != configuration["model_account_id"]
            or grant_kind is not BudgetKind.MODEL
        ):
            raise PaperTeamFactoryError("TEAM_FACTORY_GRANT_BINDING_MISMATCH")
        snapshot_hash = evidence.get("snapshot_hash")
        if type(snapshot_hash) is not str or not snapshot_hash:
            raise PaperTeamFactoryError("TEAM_FACTORY_SNAPSHOT_BINDING_INVALID")
        try:
            unavailable = (required_evidence_unavailable(
                evidence, task.instrument_ids, evidence.get("knowledge_cutoff"),
                personal_research_context=personal_research_context,
            ) if personal_research_context is not None or current_vintage_guard is not None else [])
            # A current-vintage run is the limited branch, so it needs at least
            # one declared gap.  It no longer needs a local model: a
            # user-configured cloud route is admitted, and the disclosure uses
            # are re-derived per dispatch below from the actual bound clients.
            if current_vintage_guard is not None and not unavailable:
                raise PaperTeamFactoryError("CURRENT_VINTAGE_ROUTE_NOT_READY")
            limited_synthesis = bool(unavailable)
            vintage_wire = (
                _build_current_vintage_synthesis_wire(task, evidence) if current_vintage_guard is not None else None
            )
            role_digests = research_team_v2_role_digests(
                task, compact=True, limited_synthesis=limited_synthesis, current_vintage_wire=vintage_wire,
            )
            role_rows = []
            for order, role_id in enumerate(model_roles_for_strategy(task.strategy_version), start=1):
                row = role_digests[role_id]
                selected = next(
                    item for item in configuration["team_role_routes"]
                    if item["role_id"] == role_id
                )
                role_rows.append({
                    "role_id": role_id,
                    "order": order,
                    "depends_on": list(role_dependencies_for_strategy(task.strategy_version, role_id)),
                    "prompt_digest": row["prompt_digest"],
                    "response_schema_digest": row["response_schema_digest"],
                    "primary": selected["primary"],
                    "fallbacks": list(selected["fallbacks"]),
                })
            binding = {
                "schema_id": BINDING_SCHEMA_ID,
                "run_id": expected_team_run_id(task),
                "task_id": task.task_id,
                "task_payload_digest": digest(research_task_payload(task)),
                "snapshot_id": task.snapshot_id,
                "snapshot_hash": snapshot_hash,
                "evidence_digest": digest(evidence),
                "account_id": trusted_runtime_identity["account_id"],
                "profile_id": trusted_runtime_identity["profile_id"],
                "account_profile_binding_id": trusted_runtime_identity[
                    "account_profile_binding_id"
                ],
                "strategy_version": task.strategy_version,
                "preset_id": _preset_id(str(configuration["account_id"])),
                "preset_version": configuration["strategy_version"],
                "preset_digest": configuration["digest"],
                "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
                "created_at": reading.lower.isoformat(),
                "expires_at": task.expires_at,
                "role_spec_version": ROLE_SPEC_VERSION,
                "roles": role_rows,
                "usage_grant": {
                    "grant_id": grant_id,
                    "version": grant_version,
                    "account_id": grant_account,
                },
            }
            from aq_next.research.team_binding import build_activated_team_binding, build_team_binding

            binding = build_team_binding(binding)
            if preset_activation_binding is not None:
                binding = build_activated_team_binding(
                    binding, task_id=task.task_id, activation=preset_activation_binding,
                )
            fallback_callback = (self._model_fallback_callback(
                trusted_runtime_identity=trusted_runtime_identity,
                model_grant_identity=model_grant_identity,
            ) if current_vintage_guard is None and not market_paper else None)
            disclosure_capability = None
            if self._disclosure_registry is not None and not market_paper:
                disclosure_capability = self._disclosure_registry.issue_dispatch_capability(
                    binding=binding,
                    evidence=evidence,
                    instrument_ids=task.instrument_ids,
                    required_uses=self._effective_disclosure_uses(REQUIRED_LOCAL_USES),
                )
            route_clients = self._route_clients
            if market_paper:
                route_clients = {
                    digest(route): self._route_clients[digest(route)]
                    for role in binding["roles"] for route in (role["primary"], *role["fallbacks"])
                }
            router = TrustedTeamRoleRouter(
                binding=binding,
                record_store=self._record_store,
                route_clients=route_clients,
                capacity_registry=self._capacity_registry,
                clock=self._clock,
                clock_ready=self._clock_ready,
                news_dispatch_capability=disclosure_capability,
                require_model_credential_binding=True,
                on_configured_routes_exhausted=fallback_callback,
                personal_research_dispatch_guard=self._personal_research_dispatch_guard,
                current_vintage_guard=current_vintage_guard,
                record_model_response_clock=(
                    self._record_model_response_clock if current_vintage_guard is not None else None
                ),
            )
            runner = ResearchTeamRunner(
                role_spec_version=ROLE_SPEC_VERSION,
                record_store=self._record_store,
                role_router=router,
                news_dispatch_capability=disclosure_capability,
                personal_research_context=personal_research_context,
                current_vintage_guard=current_vintage_guard,
            )
        except PaperTeamFactoryError:
            raise
        except DisclosureCoverageError as exc:
            code = exc.code
            if (type(exc) is not DisclosureCoverageError or type(code) is not str
                    or not code.startswith(("DISCLOSURE_", "NEWS_DISPATCH_"))
                    or len(code) > 160 or re.fullmatch(r"[A-Z][A-Z0-9_]*", code) is None):
                code = "TEAM_FACTORY_BINDING_INVALID"
            raise PaperTeamFactoryError(code) from None
        except Exception as exc:
            raise PaperTeamFactoryError("TEAM_FACTORY_BINDING_INVALID") from exc
        return PaperTeamRunContext(
            binding=_canonical_json_snapshot(binding)[0],
            runner=runner,
            record_store=self._record_store,
            binding_reading=reading,
            clock_reading=self._clock,
        )

    def _has_pending_model_fallback(self) -> bool:
        target = self._model_fallback_queue_target
        lock = getattr(target, "_model_fallback_lock", self._model_fallback_lock)
        with lock:
            return getattr(target, "_model_fallback_pending", None) is not None

    def _queue_model_fallback(self, factory, owner) -> bool:
        if type(factory) is not PaperTeamRunnerFactory or not callable(getattr(owner, "revoke_all", None)):
            return False
        target = self._model_fallback_queue_target
        lock = getattr(target, "_model_fallback_lock", self._model_fallback_lock)
        with lock:
            if getattr(target, "_model_fallback_pending", None) is not None:
                return False
            target._model_fallback_pending = (factory, owner)
            return True

    def _take_pending_model_fallback(self):
        target = self._model_fallback_queue_target
        lock = getattr(target, "_model_fallback_lock", self._model_fallback_lock)
        with lock:
            pending = getattr(target, "_model_fallback_pending", None)
            target._model_fallback_pending = None
            return pending

    def _set_model_fallback_status(self, status: str, reason_code: str | None) -> None:
        if status not in {
            "PENDING_NEXT_RUN", "BOUND_TO_TASK", "UNAVAILABLE",
        } or (reason_code is not None and (
            type(reason_code) is not str
            or not reason_code.isascii()
            or not reason_code.replace("_", "").isalnum()
            or not reason_code[:1].isalpha()
            or reason_code.upper() != reason_code
            or len(reason_code) > 96
        )):
            raise PaperTeamFactoryError("MODEL_FALLBACK_STATUS_INVALID")
        target = self._model_fallback_queue_target
        lock = getattr(target, "_model_fallback_lock", self._model_fallback_lock)
        with lock:
            target._model_fallback_last_status = {
                "schema": _MODEL_FALLBACK_STATUS_SCHEMA,
                "status": status,
                "reason_code": reason_code,
            }

    def model_fallback_status(self) -> dict[str, Any]:
        """Return a redacted, read-only summary of fallback discovery state."""
        target = self._model_fallback_queue_target
        lock = getattr(target, "_model_fallback_lock", self._model_fallback_lock)
        with lock:
            recorded = getattr(target, "_model_fallback_last_status", None)
            if type(recorded) is dict:
                return dict(recorded)
            builder = getattr(target, "_model_fallback_factory_builder", None)
            if callable(builder):
                return {
                    "schema": _MODEL_FALLBACK_STATUS_SCHEMA,
                    "status": "IDLE",
                    "reason_code": None,
                }
            return {
                "schema": _MODEL_FALLBACK_STATUS_SCHEMA,
                "status": "NOT_CONFIGURED",
                "reason_code": "MODEL_FALLBACK_DISCOVERY_NOT_CONFIGURED",
            }

    def _model_fallback_callback(
        self, *, trusted_runtime_identity: Mapping[str, str],
        model_grant_identity: tuple[str, int, Any, BudgetKind],
    ):
        builder = getattr(self, "_model_fallback_factory_builder", None)
        target = self._model_fallback_queue_target
        if not callable(builder):
            return None
        if not isinstance(trusted_runtime_identity, Mapping):
            target._set_model_fallback_status(
                "UNAVAILABLE", "MODEL_FALLBACK_RUNTIME_BINDING_UNAVAILABLE",
            )
            return None

        def after_configured_routes_exhausted(_role_id: str, _request_id: str) -> None:
            if target._has_pending_model_fallback():
                target._set_model_fallback_status(
                    "PENDING_NEXT_RUN", "MODEL_FALLBACK_ALREADY_QUEUED",
                )
                return
            budget_store = next((
                getattr(client, "budget_store", None)
                for client in self._route_clients.values()
                if getattr(client, "budget_store", None) is not None
            ), None)
            if budget_store is None:
                target._set_model_fallback_status(
                    "UNAVAILABLE", "MODEL_BUDGET_OWNER_UNAVAILABLE",
                )
                return
            owner = None
            try:
                expanded_factory, owner = builder(
                    profile_lease=self._record_store._profile_lease,
                    trusted_runtime_identity=trusted_runtime_identity,
                    model_grant_identity=model_grant_identity,
                    model_budget_store=budget_store,
                )
            except Exception:
                target._set_model_fallback_status(
                    "UNAVAILABLE", "MODEL_FALLBACK_DISCOVERY_FAILED",
                )
                return
            if (
                type(expanded_factory) is not PaperTeamRunnerFactory
                or expanded_factory._configuration_json == self._configuration_json
                or expanded_factory._personal_research_dispatch_guard is not self._personal_research_dispatch_guard
                or owner is None
            ):
                if owner is not None:
                    try:
                        owner.revoke_all()
                    except Exception:
                        pass
                target._set_model_fallback_status(
                    "UNAVAILABLE", "MODEL_FALLBACK_CANDIDATE_UNAVAILABLE",
                )
                return
            if not target._queue_model_fallback(expanded_factory, owner):
                try:
                    owner.revoke_all()
                except Exception:
                    pass
                target._set_model_fallback_status(
                    "UNAVAILABLE", "MODEL_FALLBACK_QUEUE_UNAVAILABLE",
                )
                return
            target._set_model_fallback_status(
                "PENDING_NEXT_RUN", "MODEL_FALLBACK_QUEUED_FOR_NEXT_RUN",
            )

        return after_configured_routes_exhausted




def _preset_id(account_id: str) -> str:
    return "paper-fixed-config-" + digest({"account_id": account_id})[:24]


__all__ = ["PaperTeamFactoryError", "PaperTeamRunnerFactory"]
