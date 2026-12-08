"""Qualification lifecycle over the original Config6 resource owners.

Diagnostics are read-only local evidence, not execution authority. Publication
requires every owner check; missing production PIT/inference/phase issuers stay
NOT_READY. No caller callback, provider DTO, ready flag or TEST capability is an
input to this module's public resource methods.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from inspect import getattr_static
import hashlib
import json
from pathlib import Path
import sqlite3
from threading import RLock, get_ident
from time import monotonic
from types import MappingProxyType
from typing import Any, Mapping
from uuid import uuid4
import weakref

from aq_next.contracts import digest
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.paper_profile import policy_binding_digest
from aq_next.persistence.ledger import (
    ClockReading, PaperLedgerStore, _PendingDurabilityCommitProof,
    _PENDING_DURABILITY_COMMIT_PROOF_TOKEN, canonical,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.persistence.path_guard import assert_regular_owned_file, assert_sqlite_owned_paths
from aq_next.providers.budgeted import BudgetStore as _OriginalUsageStore
from aq_next.research.team_binding import MARKET_PAPER_STRATEGY, model_roles_for_strategy


_LEDGER_PENDING_DURABILITY_OBSERVER = PaperLedgerStore._current_pending_durability_observation


QUALIFICATION_SCHEMA = "AQN-PAPER-RUNTIME-QUALIFICATION/1"
_OWNER_TOKEN = object()
_CAPABILITY_TOKEN = object()
_RESOURCE_FIELDS = (
    "snapshot_store", "budget_client", "ledger_clock", "research_clock",
    "snapshot_resolver", "price_resolver", "event_resolver", "research_team_runner_factory",
    "research_team_record_store", "equity_disclosure_registry",
    "research_scope_resolver", "valuation_resolver",
    "daily_listing_resolver",
    "personal_research_policy_assert_current", "personal_research_dispatch_guard",
)
_USAGE_WRITER_DESCRIPTORS = MappingProxyType({
    name: getattr_static(_OriginalUsageStore, name) for name in (
        "_connect", "_verify_integrity", "_refresh_grant_integrity", "grant",
        "assert_active", "reservation", "state", "reserve", "fail_reserved",
        "mark_dispatched", "finish_success", "finish_failure", "_finish",
    )
})


class PaperRuntimeQualificationError(RuntimeError):
    """Stable, non-secret failure; reports never contain exception text."""

    def __init__(self, code: str, *, report=None):
        self.code = code
        self.report = report
        super().__init__(code)


@dataclass(frozen=True)
class RuntimeQualificationDependency:
    key: str
    state: str
    reason_code: str | None = None
    evidence_digest: str | None = None
    evidence_details_json: str | None = None

    def as_dict(self) -> dict[str, Any]:
        result = {
            "key": self.key, "state": self.state,
            "reason_code": self.reason_code, "evidence_digest": self.evidence_digest,
        }
        if self.evidence_details_json is not None:
            result["evidence"] = json.loads(self.evidence_details_json)
        return result


@dataclass(frozen=True)
class PaperRuntimeQualificationReport:
    state: str
    account_id: str
    configuration_digest: str
    policy_digest: str
    binding_digest: str
    generation: int
    dependencies: tuple[RuntimeQualificationDependency, ...]

    @property
    def reason_codes(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(
            row.reason_code for row in self.dependencies if row.reason_code is not None
        ))

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": QUALIFICATION_SCHEMA, "state": self.state,
            "account_id": self.account_id,
            "configuration_digest": self.configuration_digest,
            "policy_digest": self.policy_digest, "binding_digest": self.binding_digest,
            "generation": self.generation, "reason_codes": list(self.reason_codes),
            "dependencies": [row.as_dict() for row in self.dependencies],
            "broker_capability": False, "live_capability": False,
        }


@dataclass(frozen=True)
class PaperPresetQualificationReport:
    """Read-only preset admission evidence from the original runtime owner."""

    state: str
    account_id: str
    preset_id: str
    preset_version: int
    preset_digest: str
    configuration_digest: str
    policy_digest: str
    runtime_binding_digest: str
    runtime_generation: int
    evidence_digest: str
    dependencies: tuple[RuntimeQualificationDependency, ...]

    @property
    def reason_codes(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(
            row.reason_code for row in self.dependencies if row.reason_code is not None
        ))

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": "AQN-PAPER-PRESET-QUALIFICATION/1",
            "state": self.state,
            "account_id": self.account_id,
            "preset_id": self.preset_id,
            "preset_version": self.preset_version,
            "preset_digest": self.preset_digest,
            "configuration_digest": self.configuration_digest,
            "policy_digest": self.policy_digest,
            "runtime_binding_digest": self.runtime_binding_digest,
            "runtime_generation": self.runtime_generation,
            "evidence_digest": self.evidence_digest,
            "reason_codes": list(self.reason_codes),
            "dependencies": [row.as_dict() for row in self.dependencies],
            "broker_capability": False,
            "live_capability": False,
        }


class PaperRuntimeQualifiedCapability:
    """Opaque, uncopyable authority for one resource/Lease generation."""

    __slots__ = (
        "_owner_ref", "_lease_ref", "_lease_nonce", "_generation",
        "_qualification_id", "_binding_digest", "_evidence_digest",
    )

    def __init__(
        self, *, owner, lease: ProfileLease, generation: int,
        binding_digest: str, evidence_digest: str, _token: object,
    ) -> None:
        if _token is not _CAPABILITY_TOKEN or type(owner) is not _RuntimeQualificationOwner:
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_PRIVATE")
        object.__setattr__(self, "_owner_ref", weakref.ref(owner))
        object.__setattr__(self, "_lease_ref", weakref.ref(lease))
        object.__setattr__(self, "_lease_nonce", lease._close_lease_nonce)
        object.__setattr__(self, "_generation", generation)
        object.__setattr__(self, "_qualification_id", str(uuid4()))
        object.__setattr__(self, "_binding_digest", binding_digest)
        object.__setattr__(self, "_evidence_digest", evidence_digest)

    def __setattr__(self, _name, _value):
        raise TypeError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_IMMUTABLE")

    def __repr__(self) -> str:
        return "<PaperRuntimeQualifiedCapability>"

    def __copy__(self):
        raise TypeError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_UNSERIALIZABLE")


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _verified(key: str, facts: object) -> RuntimeQualificationDependency:
    return RuntimeQualificationDependency(key, "VERIFIED", evidence_digest=digest(facts))


def _personal_research_dependency(key, facts, *, requested_symbols, supported_symbols):
    """Explicit personal use, not vendor authorization or observed coverage."""
    excluded = tuple(item for item in requested_symbols if item not in supported_symbols)
    details = {
        "qualification": "PERSONAL_RESEARCH", "third_party_rights": "UNKNOWN",
        "source_authorization": False, "decision_id": "D041",
        "scope_kind": "STATIC_INTERFACE_SUPPORT_NOT_DATA_COVERAGE",
        "requested_symbols": list(requested_symbols),
        "supported_symbols": list(supported_symbols),
        "excluded_symbols": list(excluded),
    }
    return RuntimeQualificationDependency(
        key, "PARTIAL_SCOPE" if excluded else "PERSONAL_RESEARCH",
        "PERSONAL_RESEARCH_SCOPE_PARTIAL" if excluded else None,
        digest([facts, details]), _canonical(details),
    )


def _dependency_satisfied(row: RuntimeQualificationDependency) -> bool:
    """Admit an owner-checked request policy only in a model capacity slot.

    BOUNDED_REQUEST_POLICY is not token-capacity verification. The collector
    alone emits it after the original capacity owner revalidates the route;
    publication still re-collects and compares the complete receipt evidence.
    """
    if type(row) is not RuntimeQualificationDependency:
        return False
    if row.state == "VERIFIED":
        return True
    if row.state == "PERSONAL_RESEARCH":
        return (
            row.key in {"market.pit.source_rights", "market.daily_facts.source_rights", "market.daily_listing.source_rights",
                        "market.daily_financial.source_rights", "daily.source.use", "daily.listing.source.use", "news.source_rights", "research.scope"}
            and row.reason_code is None
            and type(row.evidence_digest) is str and len(row.evidence_digest) == 64
            and all(ch in "0123456789abcdef" for ch in row.evidence_digest)
        )
    if (
        row.state != "BOUNDED_REQUEST_POLICY" or row.reason_code is not None
        or type(row.key) is not str or type(row.evidence_digest) is not str
        or len(row.evidence_digest) != 64
        or any(ch not in "0123456789abcdef" for ch in row.evidence_digest)
    ):
        return False
    from aq_next.research.team import MODEL_ROLE_IDS

    parts = row.key.split(".")
    if len(parts) != 5 or parts[:2] != ["model", "route"] or parts[2] not in MODEL_ROLE_IDS or parts[4] != "capacity":
        return False
    route_slot = parts[3]
    return route_slot == "primary" or (
        route_slot.startswith("fallback") and route_slot[8:].isascii()
        and route_slot[8:].isdigit() and not route_slot[8:].startswith("0")
    )


def _missing(key: str, code: str, *, invalid: bool = False) -> RuntimeQualificationDependency:
    return RuntimeQualificationDependency(key, "INVALID" if invalid else "NOT_READY", code)


def _read_bound_configuration(profile: Path, expected_json: str) -> dict[str, Any]:
    """Original parser/receipt, without the writer-constructing inspectors."""
    from aq_next.paper_account_config import FILE_NAME, _parse_body
    from aq_next.paper_account_assembly import _read_receipt, _require_sibling_files

    path = profile / FILE_NAME
    before = assert_regular_owned_file(path)
    if before is None:
        raise PaperRuntimeQualificationError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
    body = _parse_body(path.read_bytes())
    after = assert_regular_owned_file(path)
    if (
        after is None
        or (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
        != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
        or _canonical(body) != expected_json
    ):
        raise PaperRuntimeQualificationError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
    receipt = _read_receipt(profile)
    _require_sibling_files(profile)
    if (
        not isinstance(receipt, Mapping)
        or receipt["configuration_digest"] != body["digest"]
        or receipt["account_id"] != body["account_id"]
        or receipt["initial_cash"] != body["initial_cash"]
    ):
        raise PaperRuntimeQualificationError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
    return body


def _read_only_owner_state(
    path: Path, loader, *, profile_lease: ProfileLease, checkpointed: bool = False,
):
    """Bounded local read using the original owner's pure integrity verifier."""
    if type(profile_lease) is not ProfileLease:
        raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID")
    try:
        profile_lease.assert_store_path(path)
    except ProfileLeaseError as exc:
        raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID") from exc
    before = assert_sqlite_owned_paths(path, allow_missing=False)
    sidecars = tuple(Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm"))
    if any(member.exists() for member in sidecars[1:]) or (checkpointed and sidecars[0].exists()):
        raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY")
    fingerprint = None
    if checkpointed:
        from aq_next.paper_runtime_resources import _config6_budget_main_fingerprint

        fingerprint = _config6_budget_main_fingerprint(path, before)
        if fingerprint is None:
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY")
    deadline = monotonic() + 0.25
    uri = path.resolve(strict=True).as_uri() + ("?mode=ro&immutable=1" if checkpointed else "?mode=ro")
    with profile_lease.operation():
        with profile_lease.sqlite_connection_scope():
            connection = sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)
            try:
                connection.row_factory = sqlite3.Row
                connection.execute("PRAGMA query_only=ON")
                connection.set_progress_handler(lambda: int(monotonic() >= deadline), 100)
                connection.execute("BEGIN")
                result = loader(connection)
                after = assert_sqlite_owned_paths(path, allow_missing=False)
                if before is None or after is None or (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino):
                    raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_CHANGED")
                if any(member.exists() for member in sidecars[1:]):
                    raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY")
                if checkpointed and (
                    any(member.exists() for member in sidecars)
                    or _config6_budget_main_fingerprint(path, after) != fingerprint
                ):
                    raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_CHANGED")
                return result
            finally:
                connection.close()


def _read_account_qualification_state(connection):
    """Use the Ledger's exact audit verifier and durable timing facts."""
    state = PaperLedgerStore._load(connection)
    pending = tuple(
        key for key, raw in connection.execute("SELECT key,result FROM commands")
        if json.loads(raw).get("timing_status") == "PENDING_DURABILITY_CHECK"
    )
    return state, pending


def _account_authority_dependency(state, pending):
    if state.get("read_enabled") is not True:
        return _missing("account.authority", "READ_REVOKED")
    if state.get("hard_lock") is not False or "pending_commit" in state or pending:
        return _missing("account.authority", "PAPER_RUNTIME_QUALIFICATION_ACCOUNT_RECOVERY_REQUIRED")
    # New-order permission is controlled by PAUSE/RESUME, not qualification.
    return _verified("account.authority", {
        "account_id": state["account_id"], "read_enabled": True,
        "hard_lock": False, "durability": "VERIFIED",
    })


def _model_usage_writer_dependency(stores, *, profile: Path, required_routes: int):
    """Check original writer identities; never open a connection or reserve."""
    from aq_next.providers.budgeted import BudgetStore

    ready = required_routes > 0 and len(stores) == required_routes
    store = stores[0] if stores else None
    def original_method(name):
        # Class-owned integrity validators are classmethods; the writers are
        # instance methods. Inspect the descriptor without invoking either.
        # An instance shadow, including an alias to the class-bound validator,
        # cannot substitute an original owner member.
        if name in vars(store):
            return False
        descriptor = _USAGE_WRITER_DESCRIPTORS[name]
        # Comparing two lookups of the current mutable class would let a
        # replacement validator certify itself. Pin the trusted load identity.
        if getattr_static(_OriginalUsageStore, name) is not descriptor:
            return False
        bound = getattr(store, name)
        class_owned = type(descriptor) is classmethod
        return (
            getattr(bound, "__self__", None) is (_OriginalUsageStore if class_owned else store)
            and getattr(bound, "__func__", None) is (
                descriptor.__func__ if class_owned else descriptor
            )
        )
    try:
        lease = getattr(store, "_profile_lease", None)
        ready = (
            ready and BudgetStore is _OriginalUsageStore
            and type(store) is _OriginalUsageStore
            and all(member is store for member in stores)
            and type(lease) is ProfileLease
            and store.path == store._profile_store_target
            and store.path.resolve(strict=True) == (profile / "model-budget.sqlite3").resolve(strict=True)
            and all(original_method(name) for name in _USAGE_WRITER_DESCRIPTORS)
        )
        if ready:
            # Original Lease liveness and target binding are local checks;
            # never connect to the usage database or inspect a service grant.
            ProfileLease.assert_store_path(lease, store.path)
    except Exception:
        ready = False
    if not ready:
        return _missing("model.usage_store", "PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED")
    return _verified("model.usage_store", {
        "profile_identity": str(profile), "owner": "BudgetStore",
        "routes": required_routes, "limit_policy": "USAGE_ONLY",
    })


def _phase_runtime_dependencies(
    *, resources, application, profile_lease, execution_policy,
    configuration: Mapping[str, Any], manifest: Mapping[str, Any],
) -> tuple[RuntimeQualificationDependency, ...]:
    """Ask only the original market-data object's exact phase registry."""
    from aq_next.data import paper_phase_evidence as phase_owner
    from aq_next.data.paper_market_data import ObservedPaperMarketData

    resolver = resources.snapshot_resolver
    market_owner = getattr(resolver, "__self__", None)
    same_market_owner = (
        type(market_owner) is ObservedPaperMarketData
        and getattr(resolver, "__func__", None) is ObservedPaperMarketData.snapshot
    )
    registry_type = getattr(phase_owner, "PhaseEvidenceProviderRegistry", None)
    registry = getattr(market_owner, "_phase_evidence_registry", None) if same_market_owner else None
    status_type = getattr(phase_owner, "PhaseRuntimeCapabilityStatus", None)
    inspect = getattr(registry_type, "inspect_runtime_phase_capability", None)
    resource_digest = None
    resource_error = None
    try:
        resource_digest = resources.phase_selection_resources_scope_digest(
            application=application, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )
    except Exception as exc:
        code = getattr(exc, "code", None)
        resource_error = code if type(code) is str else "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID"

    result = []
    for phase in manifest["phase_execution"]["phases"]:
        phase_id = phase["phase_id"]
        key = "execution.phase." + phase_id
        if resource_error is not None:
            result.append(_missing(key, resource_error, invalid=True))
            continue
        if (
            not same_market_owner
            or not isinstance(registry_type, type)
            or type(registry) is not registry_type
        ):
            result.append(_missing(key, "PAPER_CONFIG6_PHASE_SOURCE_OWNER_NOT_IMPLEMENTED"))
            continue
        if not callable(inspect) or not isinstance(status_type, type):
            catalog = getattr(phase_owner, "_AUDITED_PHASE_SOURCE_CATALOG", None)
            code = (
                "PHASE_PROVIDER_NOT_READY"
                if isinstance(catalog, Mapping) and not catalog
                else "PAPER_CONFIG6_PHASE_STATIC_OWNER_NOT_IMPLEMENTED"
            )
            result.append(_missing(key, code))
            continue
        try:
            status = inspect(
                registry,
                phase_id,
                resources=resources,
                application=application,
                profile_lease=profile_lease,
                execution_policy=execution_policy,
                configuration_digest=configuration["digest"],
                resource_binding_digest=resource_digest,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            result.append(_missing(
                key,
                code if type(code) is str else "PAPER_CONFIG6_PHASE_STATIC_OWNER_REJECTED",
            ))
            continue
        state = getattr(status, "status", None)
        code = getattr(status, "code", None)
        qualification = getattr(status, "qualification", None)
        provider_contract_id = getattr(status, "provider_contract_id", None)
        supported_scopes = getattr(status, "supported_scopes", None)
        generations = tuple(getattr(status, name, None) for name in (
            "source_generation", "rights_generation", "revocation_generation",
        ))
        complete = (
            type(status) is status_type
            and state in {"READY", "NOT_READY", "UNKNOWN"}
            and getattr(status, "phase_id", None) == phase_id
            and getattr(status, "configuration_digest", None) == configuration["digest"]
            and getattr(status, "resource_binding_digest", None) == resource_digest
            and all(value is None or (type(value) is int and value >= 0) for value in generations)
            and (
                provider_contract_id is None
                or (type(provider_contract_id) is str and bool(provider_contract_id))
            )
            and (qualification is None or type(qualification) is str)
            and type(supported_scopes) is tuple
        )
        if not complete:
            result.append(_missing(key, "PAPER_CONFIG6_PHASE_STATIC_STATUS_INVALID", invalid=True))
        elif state != "READY" or qualification != "SOURCE":
            result.append(_missing(
                key,
                code if type(code) is str else "PAPER_CONFIG6_PHASE_SOURCE_NOT_READY",
            ))
        elif type(provider_contract_id) is not str:
            result.append(_missing(key, "PAPER_CONFIG6_PHASE_SOURCE_CONTRACT_INVALID", invalid=True))
        elif not all(type(value) is int and value > 0 for value in generations):
            result.append(_missing(key, "PAPER_CONFIG6_PHASE_SOURCE_GENERATION_INVALID", invalid=True))
        elif phase.get("scope") not in supported_scopes:
            result.append(_missing(key, "PAPER_CONFIG6_PHASE_SCOPE_NOT_SUPPORTED"))
        else:
            result.append(_verified(key, {
                "phase_id": phase_id,
                "provider_contract_id": provider_contract_id,
                "configuration_digest": status.configuration_digest,
                "resource_binding_digest": status.resource_binding_digest,
                "source_generation": status.source_generation,
                "rights_generation": status.rights_generation,
                "revocation_generation": status.revocation_generation,
                "supported_scopes": supported_scopes,
            }))
    return tuple(result)


def _runtime_scope_dependency(
    *, resources, application, profile_lease, execution_policy,
    configuration: Mapping[str, Any], issue_rights: bool = False,
) -> RuntimeQualificationDependency:
    from aq_next.paper_runtime_resources import (
        AllMarketRuntimeScopeStatus, _AllMarketResearchScopeResolver,
    )

    resolver = resources.research_scope_resolver
    if type(resolver) is not _AllMarketResearchScopeResolver:
        return _missing(
            "research.scope",
            "PAPER_CONFIG6_ALL_MARKET_SCOPE_RESOLVER_NOT_READY",
        )
    try:
        from aq_next.paper_runtime_resources import (
            ModelQualificationProbeScope, PaperRuntimeResources,
        )

        # Call exact class-owned helpers so an instance attribute/caller DTO
        # cannot replace the source owner or issue a synthetic READY row.
        scope = PaperRuntimeResources.model_qualification_probe_scope(
            resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )
        if type(scope) is not ModelQualificationProbeScope:
            raise ValueError("qualification scope type")
        resources_scope_digest = PaperRuntimeResources.phase_selection_resources_scope_digest(
            resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )
        status = _AllMarketResearchScopeResolver.inspect_runtime_scope(
            resolver,
            catalog_binding=configuration.get("catalog_binding", {}),
            configuration_digest=configuration["digest"],
            resources_scope_digest=resources_scope_digest,
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
            issue_rights=issue_rights,
        )
    except Exception as exc:
        code = getattr(exc, "code", None)
        return _missing(
            "research.scope",
            code if type(code) is str else "PAPER_CONFIG6_ALL_MARKET_SCOPE_OWNER_REJECTED",
        )
    if (
        type(status) is not AllMarketRuntimeScopeStatus
        or status.state not in {"READY", "NOT_READY", "UNKNOWN", "PERSONAL_RESEARCH"}
        or type(status.code) is not str
        or type(status.qualification) is not str
        or status.configuration_digest != configuration["digest"]
        or status.resources_scope_digest != resources_scope_digest
        or (
            status.state in {"READY", "PERSONAL_RESEARCH"}
            and status.qualified_scope_digest != scope.qualified_scope_digest
        )
        or (
            status.state not in {"READY", "PERSONAL_RESEARCH"}
            and status.qualified_scope_digest not in {"", scope.qualified_scope_digest}
        )
    ):
        return _missing("research.scope", "PAPER_CONFIG6_ALL_MARKET_SCOPE_STATUS_INVALID", invalid=True)
    if status.state == "PERSONAL_RESEARCH" and status.qualification == "PERSONAL_RESEARCH":
        return _personal_research_dependency("research.scope", {
            "configuration_digest": status.configuration_digest, "resource_binding_digest": resources_scope_digest,
            "qualified_scope_digest": status.qualified_scope_digest,
        }, requested_symbols=scope.symbols, supported_symbols=scope.symbols)
    if status.state != "READY" or status.qualification != "SOURCE":
        return _missing("research.scope", status.code)
    return _verified("research.scope", {
        "universe_mode": "ALL_MARKET",
        "configuration_digest": status.configuration_digest,
        "resources_scope_digest": status.resources_scope_digest,
        "qualified_scope_digest": status.qualified_scope_digest,
        "qualification": status.qualification,
    })


def _valuation_dependency(
    *, resources, application, configuration: Mapping[str, Any],
    ledger_state: Mapping[str, Any] | None, reading: ClockReading | None,
) -> RuntimeQualificationDependency:
    """Reuse the existing portfolio read model for a proven cash-only account."""
    if ledger_state is None or reading is None:
        return _missing("valuation", "PAPER_CONFIG6_VALUATION_LEDGER_OR_CLOCK_NOT_READY")
    try:
        from aq_next.persistence.ledger import PaperLedgerStore
        from aq_next.portfolio_view import indicative_portfolio

        runtime = getattr(application, "_runtime", None)
        ledger = getattr(runtime, "_ledger", None)
        if (
            type(ledger) is not PaperLedgerStore
            or ledger.path.resolve(strict=True) != (Path(resources._issued_runtime_qualification_owner()._profile) / "paper.sqlite3").resolve(strict=True)
        ):
            return _missing("valuation", "PAPER_CONFIG6_VALUATION_LEDGER_OWNER_MISMATCH")
        current = ledger.snapshot()
        # The original cash ledger schema is intentionally untagged. Ledger
        # classifies any of these fields as the distinct credit-control
        # schema, so require their complete absence rather than an invented
        # PAPER_CASH discriminator.
        credit_schema_markers = (
            "account_type", "state_schema", "credit_resources", "policy_binding",
            "debts", "credit_capability_status",
        )
        if (
            type(current) is not dict
            or current.get("account_id") != configuration["account_id"]
            or current.get("version") != ledger_state.get("version")
            or current.get("origin") != "PAPER_DEFAULT"
            or any(marker in current for marker in credit_schema_markers)
            or current.get("read_enabled") is not True
            or current.get("hard_lock") is not False
            or current.get("timing_pending")
            or current.get("pending_changes")
            or current.get("available_cash") is None
        ):
            return _missing("valuation", "PAPER_CONFIG6_VALUATION_LEDGER_CHANGED")
        lots = current.get("lots")
        if type(lots) is not list:
            return _missing("valuation", "PAPER_CONFIG6_VALUATION_LEDGER_INVALID", invalid=True)
        if any(type(lot) is not dict or type(lot.get("quantity")) is not int or lot["quantity"] < 0 for lot in lots):
            return _missing("valuation", "PAPER_CONFIG6_VALUATION_LEDGER_INVALID", invalid=True)
        if any(lot["quantity"] > 0 for lot in lots):
            if configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7":
                return _missing("valuation", "PAPER_CONFIG6_VALUATION_TASK_BOUND_MARKS_REQUIRED")
            from aq_next.data.paper_market_data import ObservedPaperMarketData
            from aq_next.data.paper_daily_risk_observation import validate_daily_risk_observation_marks
            from aq_next.persistence.ledger import SHANGHAI, canonical, canonical_instrument_identity

            resolver = resources.snapshot_resolver
            market = getattr(resolver, "__self__", None)
            if (type(market) is not ObservedPaperMarketData
                    or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
                    or market._runtime is not runtime):
                return _missing("valuation", "PAPER_DAILY_VALUATION_SOURCE_OWNER_MISMATCH")
            instruments = tuple(sorted({canonical_instrument_identity(lot["instrument_id"])
                                        for lot in lots if lot["quantity"] > 0}))
            spec = application._spec
            marks = market.daily_risk_observation_marks(
                instruments, reading.lower.astimezone(SHANGHAI).date().isoformat(), reading=reading,
            )
            validate_daily_risk_observation_marks(
                marks, account_id=current["account_id"], ledger_version=current["version"],
                instrument_ids=instruments, calendar_id=spec.calendar_id,
                trading_days=tuple(spec.calendar_days), policy=spec.policy, reading=reading,
            )
            if canonical(ledger.snapshot()) != canonical(current):
                return _missing("valuation", "PAPER_DAILY_VALUATION_LEDGER_CHANGED")
            return _verified("valuation", {
                "account_id": current["account_id"], "ledger_version": current["version"],
                "configuration_digest": configuration["digest"],
                "valuation_model": "DAILY_RISK_OBSERVATION",
                "daily_observation_contract_id": marks["daily_observation_contract_id"],
                "market_input_day": marks["market_input_day"], "marks_digest": marks["digest"],
                "content_hash": marks["content_hash"], "clock_origin": reading.origin,
                "clock_lower": reading.lower.isoformat(), "clock_upper": reading.upper.isoformat(),
            })
        portfolio = indicative_portfolio(current, {}, now=reading.lower)
        if (
            portfolio.get("status") != "INDICATIVE"
            or portfolio.get("market_value_estimate") != "0.00"
            or portfolio.get("missing_instruments") != []
            or portfolio.get("positions") != []
            or type(portfolio.get("net_asset_estimate")) is not str
        ):
            return _missing("valuation", "PAPER_CONFIG6_VALUATION_CASH_ONLY_NOT_PROVEN")
        return _verified("valuation", {
            "account_id": current["account_id"],
            "configuration_digest": configuration["digest"],
            "ledger_version": current["version"],
            "clock_origin": reading.origin,
            "clock_lower": reading.lower.isoformat(),
            "clock_upper": reading.upper.isoformat(),
            "valuation_model": "ORIGINAL_INDICATIVE_PORTFOLIO_CASH_ONLY",
            "portfolio_digest": digest({
                "net_asset_estimate": portfolio["net_asset_estimate"],
                "market_value_estimate": portfolio["market_value_estimate"],
            }),
        })
    except Exception:
        return _missing("valuation", "PAPER_CONFIG6_VALUATION_LEDGER_NOT_READY")


class _RuntimeQualificationOwner:
    """Constructed only by normal Resources assembly; no injectable evaluator."""

    def __init__(self, resources, profile: Path, configuration: Mapping[str, Any], *, _token: object):
        if _token is not _OWNER_TOKEN:
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_OWNER_PRIVATE")
        from aq_next.paper_account_config import _parse_body

        encoded = _canonical(dict(configuration))
        exact = _parse_body((encoded + "\n").encode("utf-8"))
        if exact.get("schema") not in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"} or _canonical(exact) != encoded:
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_CONFIGURATION_INVALID")
        self._resources_ref = weakref.ref(resources)
        self._profile = Path(profile).resolve(strict=True)
        self._configuration_json = encoded
        self._daily = exact["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
        self._resource_bindings = {name: getattr(resources, name) for name in _RESOURCE_FIELDS}
        # Capture the original lazy source graph before any publication. A
        # later READY flag or replaced Registry cannot select a new producer.
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        resolver = self._resource_bindings["snapshot_resolver"]
        market = getattr(resolver, "__self__", None)
        self._execution_market_owner = (
            market if type(market) is ObservedPaperMarketData
            and getattr(resolver, "__func__", None) is ObservedPaperMarketData.snapshot
            else None
        )
        self._execution_phase_registry = getattr(self._execution_market_owner, "_phase_evidence_registry", None)
        self._execution_price_resolver = (
            self._execution_market_owner.price_for if self._execution_market_owner is not None else None
        )
        self._lock = RLock()
        self._generation = 0
        self._source_use_generation = 0
        self._published: PaperRuntimeQualifiedCapability | None = None
        self._revoked = False
        self._retired = False
        self._historical_replay_owner = None
        self._clock_floor: tuple[datetime, datetime] | None = None
        self._manual_clock_generation = 0
        from aq_next.paper_runtime_resources import WindowsNtpClock

        clock = self._resource_bindings["ledger_clock"]
        self._scope_clock_type = WindowsNtpClock if type(clock) is WindowsNtpClock else None
        self._scope_clock_commit = (
            getattr_static(WindowsNtpClock, "commit_reading")
            if self._scope_clock_type is not None else None
        )
        self._scope_clock_status = (
            getattr_static(WindowsNtpClock, "status")
            if self._scope_clock_type is not None else None
        )
        from aq_next._paper_model_qualification import _InferenceQualificationLifecycle

        self._inference_qualification = _InferenceQualificationLifecycle(self, resources, self._profile)

    def assert_resources(self, resources) -> None:
        if self._resources_ref() is not resources:
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH")

    def _get_historical_replay_owner(self, resources):
        self.assert_resources(resources)
        with self._lock:
            if self._retired or self._revoked:
                from aq_next.paper_replay_qualification import PaperReplayQualificationError

                raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_RETIRED")
            current = self._historical_replay_owner
        if current is not None:
            return current

        from aq_next.paper_replay_qualification import _create_historical_replay_owner

        candidate = _create_historical_replay_owner(self, resources, self._profile)
        with self._lock:
            if self._retired or self._revoked:
                candidate.retire()
                from aq_next.paper_replay_qualification import PaperReplayQualificationError

                raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_RETIRED")
            current = self._historical_replay_owner
            if current is None:
                self._historical_replay_owner = candidate
                return candidate
        candidate.retire()
        return current

    def inspect_historical_replay_qualification(
        self, *, resources, application, profile_lease, execution_policy,
    ):
        from aq_next.paper_replay_qualification import (
            PaperReplayQualificationError, ReplayQualificationReport,
        )

        try:
            replay_owner = self._get_historical_replay_owner(resources)
            return replay_owner.inspect(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except (PaperRuntimeQualificationError, PaperReplayQualificationError) as exc:
            return ReplayQualificationReport("NOT_READY", (exc.code,))
        except Exception:
            return ReplayQualificationReport(
                "NOT_READY", ("PAPER_REPLAY_OWNER_BINDING_INVALID",),
            )

    def _retire_historical_replay_owner(self) -> None:
        with self._lock:
            replay_owner = self._historical_replay_owner
        if replay_owner is not None:
            replay_owner.retire()

    def _original_clock_reading(self, *, configuration: Mapping[str, Any], strict_daily=False):
        """Retain legacy collection semantics; fence new daily scope reads."""
        from aq_next.paper_runtime_resources import WindowsNtpClock, _resolve_clock_source

        clock = self._resource_bindings["ledger_clock"]
        if type(clock) is not WindowsNtpClock:
            raise PaperRuntimeQualificationError(
                "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
            )
        source = _resolve_clock_source(configuration["clock_binding_id"])
        if strict_daily:
            if (self._scope_clock_type is not WindowsNtpClock
                    or getattr_static(WindowsNtpClock, "commit_reading") is not self._scope_clock_commit
                    or "commit_reading" in vars(clock)
                    or getattr(clock, "_monotonic", None) is not monotonic
                    or getattr(clock, "_source", None) is not source):
                raise PaperRuntimeQualificationError(
                    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
                )
            # Reject a foreign descriptor before invoking it. Use the captured
            # original function on this exact clock, not mutable dispatch.
            candidate = self._scope_clock_commit(clock)
        else:
            candidate = clock.commit_reading()
        if (
            type(candidate) is not ClockReading
            or candidate.origin != source.provider_id
            or type(candidate.lower) is not datetime
            or type(candidate.upper) is not datetime
            or candidate.lower.tzinfo is None
            or candidate.upper.tzinfo is None
            or candidate.lower.utcoffset() is None
            or candidate.upper.utcoffset() is None
            or candidate.lower > candidate.upper
        ):
            raise PaperRuntimeQualificationError(
                "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
            )
        with self._lock:
            floor = self._clock_floor
            if floor is not None and (candidate.lower < floor[0] or candidate.upper < floor[1]):
                raise PaperRuntimeQualificationError("PAPER_TRUSTED_CLOCK_ROLLBACK")
            self._clock_floor = candidate.lower, candidate.upper
        return candidate, source

    def _daily_execution_consumers_binding(
        self, *, resources, application, profile_lease, execution_policy,
    ):
        """Check the original dormant daily graph; never admit data or orders."""
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.execution.coordinator import PaperCoordinator
        from aq_next.paper_application import PaperApplication
        from aq_next.runtime import ApplicationRuntime

        self.assert_resources(resources)
        configuration = json.loads(self._configuration_json)
        runtime = getattr(application, "_runtime", None)
        runner = getattr(getattr(application, "_scheduler", None), "_runner", None)
        market = self._execution_market_owner
        coordinator = getattr(runtime, "_coordinator", None)
        coordinator = getattr(coordinator, "_coordinator", coordinator)
        bound = getattr(runtime, "_daily_research_spec", None)
        try:
            profile_lease.assert_owner()
            valid = (
                self._daily and not self._retired
                and type(application) is PaperApplication
                and type(runtime) is ApplicationRuntime
                and type(profile_lease) is ProfileLease
                and profile_lease.profile_root.resolve(strict=True) == self._profile
                and application._profile_lease is profile_lease
                and application._runtime_qualification_resources is resources
                and application._spec.account_configuration_schema == configuration["schema"]
                and application._spec.account_configuration_digest == configuration["digest"]
                and application._account_configuration_digest == configuration["digest"]
                and application._spec.policy is execution_policy
                and bound is not None and bound.policy is execution_policy
                and bound.account_configuration_digest == configuration["digest"]
                and runtime._ledger.profile_lease is profile_lease
                and runtime._ledger.clock is resources.ledger_clock
                and runtime._snapshot_store is resources.snapshot_store
                and type(market) is ObservedPaperMarketData
                and market._runtime is runtime and market._clock is resources.ledger_clock
                and market._phase_evidence_registry is None
                and resources.snapshot_resolver is self._resource_bindings["snapshot_resolver"]
                and getattr(resources.snapshot_resolver, "__self__", None) is market
                and getattr(resources.snapshot_resolver, "__func__", None) is ObservedPaperMarketData.snapshot
                and resources.valuation_resolver is self._resource_bindings["valuation_resolver"]
                and getattr(resources.valuation_resolver, "__self__", None) is market
                and getattr(resources.valuation_resolver, "__func__", None) is ObservedPaperMarketData.daily_decision_valuation_marks
                and runtime._valuation_resolver is resources.valuation_resolver
                and type(coordinator) is PaperCoordinator
                and coordinator.ledger is runtime._ledger
                and coordinator.profile_lease is profile_lease
                and coordinator._valuation_resolver is resources.valuation_resolver
                and resources.daily_listing_resolver is self._resource_bindings["daily_listing_resolver"]
                and getattr(resources.daily_listing_resolver, "__self__", None) is market
                and getattr(resources.daily_listing_resolver, "__func__", None) is ObservedPaperMarketData.daily_listing_facts
                and coordinator._daily_listing_resolver is resources.daily_listing_resolver
                and runner is not None and runner._runtime is runtime
                and runner._snapshot_resolver is resources.snapshot_resolver
                and resources.price_resolver is self._resource_bindings["price_resolver"]
                and resources.event_resolver is self._resource_bindings["event_resolver"]
                and (application._event_resolver is None or application._event_resolver is market)
                and (runner._event_resolver is None or runner._event_resolver is market)
                and (coordinator._price_resolver is None or coordinator._price_resolver is self._execution_price_resolver)
                and _canonical(execution_policy.manifest())
                    == _canonical(configuration["daily_execution_bundle"]["policy_manifest"])
                and self._inference_qualification._application_ref is not None
                and self._inference_qualification._application_ref() is application
            )
            if not valid:
                raise ValueError("daily owner graph changed")
        except Exception:
            raise PaperRuntimeQualificationError("PAPER_DAILY_EXECUTION_OWNER_BINDING_INVALID") from None
        return self._execution_price_resolver, market

    def _daily_source_dependencies(self, *, resources, application, profile_lease, execution_policy):
        from aq_next.data.paper_daily_source_consumer import daily_source_static_binding, _current_rights
        from aq_next.persistence.ledger import canonical_instrument_identity

        rows = []
        try:
            _quote, market = self._daily_execution_consumers_binding(
                resources=resources, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
            binding = daily_source_static_binding(market, application._spec)
            rows.append(_verified("daily.source.binding", binding))
            personal_policy = binding.get("research_policy")
            supported = tuple(symbol for symbol in market.symbols if personal_policy is None
                              or symbol.rsplit(".", 1)[-1] in personal_policy["supported_exchanges"])
            instruments = tuple(sorted(canonical_instrument_identity(symbol) for symbol in supported))
            rights = _current_rights(market, application._spec, instruments)
            from aq_next.data.paper_daily_listing_source import _current_listing_rights

            facts = {
                "source_contract_id": rights.provider_contract_id,
                "purpose": rights.purpose, "evidence_digest": rights.evidence_digest,
                "source_generation": rights.source_generation,
                "rights_generation": rights.rights_generation,
                "revocation_generation": rights.revocation_generation,
            }
            if personal_policy is not None:
                rows.append(_personal_research_dependency(
                    "daily.source.use", facts,
                    requested_symbols=market.symbols, supported_symbols=supported,
                ))
                try:
                    listing_rights = _current_listing_rights(market, application._spec, instruments)
                    rows.append(_personal_research_dependency("daily.listing.source.use", {
                        "source_contract_id": listing_rights.provider_contract_id,
                        "purpose": listing_rights.purpose, "evidence_digest": listing_rights.evidence_digest,
                    }, requested_symbols=market.symbols, supported_symbols=listing_rights.symbols))
                except Exception as exc:
                    rows.append(_missing("daily.listing.source.use", getattr(exc, "code", "PAPER_DAILY_LISTING_WAITING_OBSERVATION")))
            else:
                listing_rights = _current_listing_rights(market, application._spec, instruments)
                rows.append(_verified("daily.listing.source.use", {
                    "source_contract_id": listing_rights.provider_contract_id,
                    "purpose": listing_rights.purpose, "evidence_digest": listing_rights.evidence_digest,
                }))
                rows.append(_verified("daily.source.use", facts))
        except Exception as exc:
            code = getattr(exc, "code", None)
            rows.append(_missing("daily.source.use", code if type(code) is str else "PAPER_DAILY_SOURCE_NOT_QUALIFIED"))
            return tuple(rows)
        if not callable(getattr(market, "daily_price_reference_for", None)):
            rows.append(_missing("daily.price_reference", "PAPER_DAILY_REFERENCE_SOURCE_NOT_IMPLEMENTED"))
        else:
            rows.append(_verified("daily.price_reference", {"contract_id": "AQN-PAPER-DAILY-DECISION-VALUATION/1"}))
        return tuple(rows)

    def daily_scope_clock_reading(
        self, *, resources, application, profile_lease, execution_policy,
    ) -> ClockReading:
        """Read only the original bound daily clock; publish no authority."""
        self.assert_resources(resources)
        with self._lock:
            if self._retired:
                raise PaperRuntimeQualificationError(
                    "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CLOSED"
                )
        changed = [
            name for name, expected in self._resource_bindings.items()
            if getattr(resources, name) is not expected
        ]
        if changed:
            raise PaperRuntimeQualificationError(
                "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CHANGED"
            )
        configuration = json.loads(self._configuration_json)
        if not self._daily:
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_EXECUTION_OWNER_BINDING_INVALID"
            )
        if type(profile_lease) is not ProfileLease:
            raise PaperRuntimeQualificationError(
                "PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID"
            )
        try:
            profile_lease.assert_owner()
            if profile_lease.profile_root.resolve(strict=True) != self._profile:
                raise PaperRuntimeQualificationError(
                    "PAPER_RUNTIME_QUALIFICATION_LEASE_MISMATCH"
                )
            with profile_lease.operation():
                _read_bound_configuration(self._profile, self._configuration_json)
                manifest = configuration["daily_execution_bundle"]["policy_manifest"]
                policy_ok = type(execution_policy) is PaperDefaultPolicy
                if policy_ok:
                    try:
                        policy_ok = (
                            _canonical(execution_policy.manifest()) == _canonical(manifest)
                            and execution_policy.policy_id == configuration["policy_id"]
                            and policy_binding_digest(execution_policy.manifest())
                            == configuration["policy_digest"]
                        )
                    except Exception:
                        policy_ok = False
                if not policy_ok:
                    raise PaperRuntimeQualificationError(
                        "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH"
                    )
                self._daily_execution_consumers_binding(
                    resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                )
                from aq_next.paper_runtime_resources import WindowsNtpClock

                clock = self._resource_bindings["ledger_clock"]
                if type(clock) is WindowsNtpClock and getattr(clock, "_monotonic", None) is not monotonic:
                    raise PaperRuntimeQualificationError(
                        "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
                    )
                reading, _source = self._original_clock_reading(
                    configuration=configuration, strict_daily=True,
                )
        except ProfileLeaseError as exc:
            code = exc.code if exc.code in {
                "PROFILE_LEASE_NOT_OWNER", "PROFILE_PATH_UNTRUSTED",
                "PROFILE_LEASE_CLOSE_BUSY", "PROFILE_SNAPSHOT_BUSY",
            } else "PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID"
            raise PaperRuntimeQualificationError(code) from None
        except OSError:
            raise PaperRuntimeQualificationError("PROFILE_PATH_UNTRUSTED") from None
        return reading

    def binding(self, resources) -> dict[str, Any]:
        self.assert_resources(resources)
        configuration = json.loads(self._configuration_json)
        return {
            "schema": configuration["schema"],
            "account_id": configuration["account_id"],
            "configuration_digest": configuration["digest"],
            "configuration_canonical_json": self._configuration_json,
            "policy_digest": configuration["policy_digest"],
            "execution_bundle_canonical_json": _canonical(configuration[
                "daily_execution_bundle" if self._daily else "execution_bundle"
            ]),
            "phase_execution_binding_canonical_json": (
                None if self._daily else _canonical(configuration["phase_execution_binding"])
            ),
        }

    def execution_consumers_binding(
        self, *, resources, application, profile_lease, execution_policy,
    ):
        """Check original dormant/attached consumers without source access.

        This local identity check is not qualification or event authority. It
        also keeps an already accepted order on its original source after
        model/service qualification is revoked; that source still has to issue
        and revalidate the order's own event capability.
        """
        if self._daily:
            return self._daily_execution_consumers_binding(
                resources=resources, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
        from aq_next.execution.coordinator import PaperCoordinator

        self.assert_resources(resources)
        market = self._execution_market_owner
        resolver = self._resource_bindings["snapshot_resolver"]
        registry = self._execution_phase_registry
        quote = self._execution_price_resolver
        bound_app = self._inference_qualification._application_ref
        runtime = getattr(application, "_runtime", None)
        runner = getattr(getattr(application, "_scheduler", None), "_runner", None)
        coordinator = getattr(runtime, "_coordinator", None)
        coordinator = getattr(coordinator, "_coordinator", coordinator)
        configuration = json.loads(self._configuration_json)
        try:
            profile_lease.assert_owner()
            valid = (
                not self._retired
                and type(profile_lease) is ProfileLease
                and profile_lease.profile_root.resolve(strict=True) == self._profile
                and bound_app is not None and bound_app() is application
                and getattr(application, "_runtime_qualification_resources", None) is resources
                and getattr(application, "_profile_lease", None) is profile_lease
                and application._spec.policy is execution_policy
                and application._account_configuration_digest == configuration["digest"]
                and application._spec.account_id == configuration["account_id"]
                and type(market) is ObservedPaperMarketData
                and resources.snapshot_resolver is resolver
                and getattr(resolver, "__self__", None) is market
                and getattr(resolver, "__func__", None) is ObservedPaperMarketData.snapshot
                and type(registry) is PhaseEvidenceProviderRegistry
                and market._phase_evidence_registry is registry
                and market._clock is resources.ledger_clock
                and market._phase_source_clock is resources.ledger_clock
                and resources.ledger_clock is self._resource_bindings["ledger_clock"]
                and ObservedPaperMarketData.is_bound_to_runtime(market, runtime) is True
                and market._runtime is runtime
                and getattr(quote, "__self__", None) is market
                and getattr(quote, "__func__", None) is ObservedPaperMarketData.price_for
                and resources.price_resolver is self._resource_bindings["price_resolver"]
                and resources.event_resolver is self._resource_bindings["event_resolver"]
                and (resources.price_resolver is None or resources.price_resolver is quote)
                and (resources.event_resolver is None or resources.event_resolver is market)
                and runner is not None and runner._runtime is runtime
                and runner._snapshot_resolver is resolver
                and type(coordinator) is PaperCoordinator
                and coordinator.ledger is runtime._ledger
                and coordinator.profile_lease is profile_lease
                and coordinator._phase_selection_resolver is market
                and (application._event_resolver is None or application._event_resolver is market)
                and (runner._event_resolver is None or runner._event_resolver is market)
                and (coordinator._price_resolver is None or coordinator._price_resolver is quote)
            )
            activated = getattr(application, "_runtime_execution_owner", None)
            if activated is not None:
                valid = valid and (
                    activated is market
                    and application._event_resolver is market
                    and runner._event_resolver is market
                    and coordinator._price_resolver is quote
                )
            if not valid:
                raise ValueError("execution owner changed")
        except Exception:
            raise PaperRuntimeQualificationError(
                "PAPER_RUNTIME_QUALIFICATION_EXECUTION_BINDING_INVALID",
            ) from None
        return quote, market

    def qualified_execution_consumers(
        self, capability, *, resources, application, profile_lease, execution_policy,
    ):
        """Derive original consumers only from the currently issued capability."""
        self.revalidate(
            capability, resources=resources, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )
        try:
            consumers = self.execution_consumers_binding(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except PaperRuntimeQualificationError:
            self.revoke()
            raise
        with self._lock:
            if capability is not self._published or capability._generation != self._generation:
                raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_NOT_ISSUED")
        return consumers

    def _daily_source_use_epoch(self) -> dict[str, Any]:
        """Describe daily source-owner state without publication generation.

        This is only a scope input. It must change when the local source
        owners revoke/retire or their source/rights generations and daily
        factory revision change; ordinary runtime publication must not change
        it.
        """
        market = self._execution_market_owner
        registry = self._resource_bindings.get("equity_disclosure_registry")
        factory = None
        if market is not None:
            factories = getattr(market, "_provider_factories", None)
            if type(factories) in (tuple, list) and len(factories) == 1:
                factory = factories[0]
        epoch = {
            "owner_source_use_generation": self._source_use_generation,
            "market_source_rights_generation": getattr(
                market, "_qualification_source_rights_generation", None,
            ),
            "market_manual_quote_generation": getattr(
                market, "_manual_quote_generation", None,
            ),
            "news_rights_generation": getattr(
                registry, "_static_model_rights_generation", None,
            ),
            "news_revocation_generation": getattr(
                registry, "_static_model_rights_revocation_generation", None,
            ),
            "daily_factory_identity": id(factory) if factory is not None else None,
            "daily_factory_source_revision": (
                getattr(factory, "source_revision", None)
                if factory is not None else None
            ),
        }
        if type(epoch["market_source_rights_generation"]) is not int or (
            epoch["market_source_rights_generation"] < 0
        ) or type(epoch["market_manual_quote_generation"]) is not int or (
            epoch["market_manual_quote_generation"] < 0
        ):
            raise ValueError("daily source owner generation")
        for name in ("news_rights_generation", "news_revocation_generation"):
            value = epoch[name]
            if registry is not None and (type(value) is not int or value < 0):
                raise ValueError("daily news source generation")
        revision = epoch["daily_factory_source_revision"]
        if factory is not None and (type(revision) is not str or not revision):
            raise ValueError("daily source revision")
        return epoch

    def phase_selection_resources_scope_digest(
        self, *, resources, application, profile_lease, execution_policy,
    ) -> str:
        """Bind phase selection to the exact live App/Resources/Lease/Policy.

        The digest is descriptive input for the original phase-selection
        owner. It does not attest source-use rights, phase capability, or an
        order event. Daily source scope uses a separate source-use epoch so a
        publication counter change does not reinterpret unchanged source
        evidence; root phase selection remains publication-generation bound.
        """
        return self._resources_scope_digest(
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )

    def daily_read_resources_scope_digest(
        self, *, resources, application, profile_lease, execution_policy,
        _validated_daily_read_view=None,
    ) -> str:
        """Describe the current account/order data view without readiness."""
        try:
            if _validated_daily_read_view is None:
                view = self._current_daily_read_view(
                    resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                )
            else:
                from aq_next.daily_scope_source import _DailyScopeSourceView

                view = _validated_daily_read_view
                if (
                    type(view) is not _DailyScopeSourceView
                    or view.owner is not self._execution_market_owner
                    or view.resources is not resources
                    or view.application is not application
                    or view.application._profile_lease is not profile_lease
                    or view.spec.policy is not execution_policy
                    or view.purpose != "COMMITTED_ORDER"
                    or view.task is not None
                ):
                    raise ValueError("validated committed-order read view")
            return self._resources_scope_digest(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                daily_read_view=view,
            )
        except PaperRuntimeQualificationError:
            raise
        except Exception:
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_READ_RESOURCES_SCOPE_INVALID",
            ) from None

    def historical_replay_resources_scope_digest(
        self, *, resources, application, profile_lease, execution_policy,
    ) -> str:
        """Bind replay inspection to the original root graph and live generations.

        CONFIG/7 uses its daily root scope, while CONFIG/6 keeps its original
        phase scope.  The extra local facts make clock, source, model, control,
        runtime and spec replacement invalidate the same replay owner without
        reading a provider, SnapshotStore or model.
        """
        from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import WindowsNtpClock, _resolve_clock_source

        self.assert_resources(resources)
        if type(application) is not PaperApplication:
            raise PaperRuntimeQualificationError("PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID")
        if self._daily:
            self._daily_execution_consumers_binding(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            root_scope_digest = self._resources_scope_digest(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        else:
            self.execution_consumers_binding(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            root_scope_digest = self.phase_selection_resources_scope_digest(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )

        configuration = json.loads(self._configuration_json)
        runtime = application._runtime
        market = self._execution_market_owner
        if (
            type(market) is not ObservedPaperMarketData
            or resources.snapshot_resolver is not self._resource_bindings["snapshot_resolver"]
            or getattr(resources.snapshot_resolver, "__self__", None) is not market
            or getattr(resources.snapshot_resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
        ):
            raise PaperRuntimeQualificationError("PAPER_REPLAY_MARKET_OWNER_INVALID")

        clock = resources.ledger_clock
        if type(clock) is not WindowsNtpClock or clock is not self._resource_bindings["ledger_clock"]:
            raise PaperRuntimeQualificationError("PAPER_REPLAY_WALL_CLOCK_NOT_READY")
        source = _resolve_clock_source(configuration.get("clock_binding_id"))
        clock_generation = getattr(clock, "calibration_generation", None)
        if (
            clock._source != source or clock.provider_id != source.provider_id
            or type(clock_generation) is not int or clock_generation < 1
        ):
            raise PaperRuntimeQualificationError("PAPER_REPLAY_WALL_CLOCK_BINDING_INVALID")

        factories = getattr(market, "_provider_factories", None)
        if type(factories) not in (tuple, list):
            raise PaperRuntimeQualificationError("PAPER_REPLAY_MARKET_OWNER_INVALID")
        factory_bindings = []
        for factory in factories:
            source_revision = getattr(factory, "source_revision", None)
            if source_revision is not None and (type(source_revision) is not str or not source_revision):
                raise PaperRuntimeQualificationError("PAPER_REPLAY_MARKET_OWNER_INVALID")
            factory_bindings.append({
                "identity": id(factory),
                "type": f"{type(factory).__module__}.{type(factory).__qualname__}",
                "provider_id": getattr(factory, "provider_id", None),
                "provider_contract_id": getattr(factory, "provider_contract_id", None),
                "source_revision": source_revision,
            })

        inference = self._inference_qualification
        with inference._lock:
            model_epoch = inference._permit_epoch
            model_receipt_ids = tuple(sorted(
                [id(inference._receipt)] if inference._receipt is not None else []
            )) + tuple(sorted(id(receipt) for receipt in inference._daily_scope_receipts.values()))
        if type(model_epoch) is not int or model_epoch < 0:
            raise PaperRuntimeQualificationError("PAPER_REPLAY_MODEL_QUALIFICATION_NOT_READY")

        gate, control_epoch = _InferenceQualificationLifecycle._control_state(application)
        if not _InferenceQualificationLifecycle._control_is_current(
            application, gate, control_epoch,
        ):
            raise PaperRuntimeQualificationError("PAPER_REPLAY_CONTROL_STATE_NOT_READY")

        spec = application._spec
        daily_spec = getattr(runtime, "_daily_research_spec", None)
        body = {
            "schema": "AQN-PAPER-HISTORICAL-REPLAY-ROOT-RESOURCES-SCOPE/1",
            "runtime_owner_scope_digest": root_scope_digest,
            "configuration_digest": configuration["digest"],
            "application_identity": id(application),
            "runtime_identity": id(runtime),
            "ledger_identity": id(runtime._ledger),
            "snapshot_store_identity": id(resources.snapshot_store),
            "spec_identity": id(spec),
            "spec_account_id": spec.account_id,
            "spec_configuration_schema": spec.account_configuration_schema,
            "spec_configuration_digest": spec.account_configuration_digest,
            "spec_policy_identity": id(spec.policy),
            "spec_policy_manifest": spec.policy.manifest(),
            "daily_research_spec_identity": id(daily_spec) if daily_spec is not None else None,
            "daily_research_policy_identity": id(daily_spec.policy) if daily_spec is not None else None,
            "market_owner_identity": id(market),
            "provider_factories": factory_bindings,
            "daily_source_use_epoch": self._daily_source_use_epoch(),
            "disclosure_registry_identity": (
                id(resources.equity_disclosure_registry)
                if resources.equity_disclosure_registry is not None else None
            ),
            "phase_registry_identity": (
                id(getattr(market, "_phase_evidence_registry", None))
                if getattr(market, "_phase_evidence_registry", None) is not None else None
            ),
            "inference_owner_identity": id(inference),
            "model_permit_epoch": model_epoch,
            "model_receipt_identities": list(model_receipt_ids),
            "clock_identity": id(clock),
            "clock_binding_id": source.binding_id,
            "clock_provider_id": source.provider_id,
            "clock_generation": clock_generation,
            "control_gate_identity": id(gate),
            "control_epoch": control_epoch,
        }
        return digest(body)

    @staticmethod
    def _personal_manual_control(application):
        from aq_next.paper_application import _AutomaticPermitGate, _InterventionTicket
        from aq_next.paper_scheduler import PaperScheduler

        gate, scheduler, runtime = application._intervention_gate, application._scheduler, application._runtime
        if (type(gate) is not _AutomaticPermitGate or type(scheduler) is not PaperScheduler
                or runtime._automatic_permit_gate is not gate
                or runtime._emergency_control_owner is not scheduler
                or scheduler._profile_lease is not application._profile_lease):
            raise PaperRuntimeQualificationError("PERSONAL_MANUAL_ORDER_CONTROL_CHANGED")
        with gate._lock:
            ticket = gate._current_ticket()
            if (gate._active_runs or gate._advisory_model_active
                    or gate.current_permit() is not None
                    or gate.current_team_recovery_permit() is not None
                    or (ticket is None and gate._pending)
                    or (ticket is not None and (
                        type(ticket) is not _InterventionTicket
                        or ticket.action not in {"MANUAL_ORDER", "MANUAL_ORDER_PREVIEW", "MANUAL_ORDER_PREVIEW_CONFIRM"}
                        or ticket.epoch != gate._epoch
                        or gate._tickets.get((ticket.command_key, ticket.fingerprint)) is not ticket
                        or gate._pending != ticket.refs or len(gate._tickets) != 1
                    ))):
                raise PaperRuntimeQualificationError("PERSONAL_MANUAL_ORDER_CONTROL_CHANGED")
            return id(gate), gate._epoch, id(ticket) if ticket is not None else None

    @staticmethod
    def _manual_pending_replace_delta_matches(
        *, application, preview_record, command_key, ledger_key, request, result,
        before_state, current_state,
    ):
        """Match one CONFIG7 replacement to its exact old/new order-row delta."""
        try:
            from aq_next.persistence.ledger import TERMINAL, _cancel_partial_remainder

            operation_request = preview_record.get("operation_request")
            operation_call = preview_record.get("operation_call")
            replacement_terms = (
                operation_request.get("terms") if type(operation_request) is dict else None
            )
            payload = request.get("payload") if type(request) is dict else None
            if (application._spec.account_configuration_schema
                    != "AQN-PAPER-ACCOUNT-CONFIG/7"
                    or preview_record.get("operation") != "REPLACE"
                    or preview_record.get("command_key") != command_key
                    or type(operation_request) is not dict
                    or set(operation_request) != {"action", "order_id", "terms"}
                    or operation_request.get("action") != "REPLACE"
                    or type(replacement_terms) is not dict
                    or type(operation_call) is not dict
                    or set(operation_call) != {"command_key", "order_id", "terms"}
                    or operation_call.get("command_key") != command_key
                    or operation_call.get("order_id") != operation_request.get("order_id")
                    or operation_call.get("terms") != replacement_terms
                    or type(payload) is not dict
                    or set(payload) not in (
                        {"action", "order_id", "terms"},
                        {"action", "order_id", "terms", "risk_admission"},
                    )
                    or payload.get("action") != "REPLACE"
                    or payload.get("order_id") != operation_request.get("order_id")
                    or payload.get("terms") != replacement_terms
                    or request.get("expected_version") != before_state.get("version")
                    or type(result) is not dict):
                return False

            old_order_id = operation_request.get("order_id")
            before_orders = before_state.get("orders")
            current_orders = current_state.get("orders")
            if (type(old_order_id) is not str
                    or type(before_orders) is not dict
                    or type(current_orders) is not dict):
                return False
            old_before = before_orders.get(old_order_id)
            original_terms = old_before.get("terms") if type(old_before) is dict else None
            if (type(old_before) is not dict
                    or old_before.get("state") in TERMINAL
                    or type(original_terms) is not dict
                    or hashlib.sha256(canonical(original_terms).encode("utf-8")).hexdigest()
                        != preview_record.get("original_terms_digest")
                    or operation_call.get("order_id") != old_order_id
                    or before_state.get("account_id") != preview_record.get("account_id")
                    or current_state.get("account_id") != preview_record.get("account_id")
                    or result.get("state") != "ACCEPTED"
                    or result.get("version") != before_state.get("version", -1) + 1
                    or result.get("timing_status") != "VERIFIED"
                    or any(original_terms.get(field) != replacement_terms.get(field)
                           for field in ("instrument_id", "side", "target_date"))):
                return False

            new_order_id = "O-" + hashlib.sha256(ledger_key.encode("utf-8")).hexdigest()[:24]
            if (new_order_id == old_order_id
                    or new_order_id in before_orders
                    or result.get("order_id") != new_order_id
                    or set(current_orders) != set(before_orders) | {new_order_id}
                    or any(canonical(current_orders.get(key)) != canonical(value)
                           for key, value in before_orders.items()
                           if key != old_order_id)):
                return False

            expected_old = json.loads(canonical(old_before))
            _cancel_partial_remainder(expected_old)
            expected_old["state"] = "REPLACED"
            expected_old["reserved_cash"] = "0.00"
            if canonical(current_orders.get(old_order_id)) != canonical(expected_old):
                return False

            replacement = current_orders.get(new_order_id)
            if (type(replacement) is not dict
                    or replacement.get("order_id") != new_order_id
                    or replacement.get("state") != "ACCEPTED"
                    or replacement.get("terms") != replacement_terms):
                return False
            if "risk_admission" in payload:
                if replacement.get("risk_admission") != payload["risk_admission"]:
                    return False
            elif "risk_admission" in replacement or "quota_amount" in replacement:
                return False

            try:
                before_clock_lower = datetime.fromisoformat(before_state["last_clock_lower"])
                before_clock_upper = datetime.fromisoformat(before_state["last_clock_upper"])
                current_clock_lower = datetime.fromisoformat(current_state["last_clock_lower"])
                current_clock_upper = datetime.fromisoformat(current_state["last_clock_upper"])
                durable_at_upper = result.get("durable_at_upper")
                if (type(durable_at_upper) is not str
                        or current_state.get("last_clock_upper") != durable_at_upper):
                    return False
                verified_clock_upper = datetime.fromisoformat(durable_at_upper)
            except (KeyError, TypeError, ValueError):
                return False
            clock_values = (
                before_clock_lower, before_clock_upper,
                current_clock_lower, current_clock_upper, verified_clock_upper,
            )
            if (any(value.tzinfo is None or value.utcoffset() is None for value in clock_values)
                    or before_clock_lower > before_clock_upper
                    or current_clock_lower > current_clock_upper
                    or current_clock_lower < before_clock_lower
                    or current_clock_upper < before_clock_upper
                    or verified_clock_upper != current_clock_upper):
                return False

            before_rest = {key: value for key, value in before_state.items()
                           if key not in {"version", "orders", "last_clock_lower", "last_clock_upper"}}
            current_rest = {key: value for key, value in current_state.items()
                            if key not in {"version", "orders", "last_clock_lower", "last_clock_upper"}}
            return (current_state.get("version") == before_state.get("version", -1) + 1
                    and canonical(before_rest) == canonical(current_rest))
        except Exception:
            return False

    @staticmethod
    def _manual_pending_scope_matches(
        *, resources, application, profile_lease, execution_policy, ledger,
        view, fence, observation, pending_snapshot,
    ):
        """Match one active Runtime fence to its exact ACCEPT or REPLACE Ledger proof."""
        try:
            from aq_next.daily_scope_account import DailyScopeAccountContext
            from aq_next.paper_application import PaperApplication

            if (type(ledger) is not PaperLedgerStore
                    or getattr(PaperLedgerStore, "_current_pending_durability_observation", None)
                        is not _LEDGER_PENDING_DURABILITY_OBSERVER
                    or getattr(ledger, "profile_lease", None) is not profile_lease
                    or type(application) is not PaperApplication
                    or application._spec.policy is not execution_policy
                    or application._profile_lease is not profile_lease
                    or application._runtime._ledger is not ledger
                    or application._runtime_qualification_resources is not resources
                    or getattr(fence, "active", None) is not True
                    or getattr(fence, "view", None) is not view
                    or getattr(fence, "runtime", None) is not application._runtime
                    or getattr(fence, "application", None) is not application
                    or getattr(fence, "resources", None) is not resources
                    or getattr(fence, "profile_lease", None) is not profile_lease
                    or getattr(fence, "ledger", None) is not ledger):
                return False
            preview_record = getattr(fence, "preview_record", None)
            confirmation = getattr(fence, "receipt_record", None)
            confirm_request = getattr(fence, "confirm_request", None)
            command_key = getattr(fence, "command_key", None)
            expected_version = getattr(fence, "expected_ledger_version", None)
            expected_binding = getattr(fence, "expected_binding", None)
            operation = preview_record.get("operation") if type(preview_record) is dict else None
            if (type(preview_record) is not dict or type(confirmation) is not dict
                    or type(confirm_request) is not dict
                    or type(command_key) is not str or not command_key
                    or type(expected_version) is not int or expected_version < 0
                    or type(expected_binding) is not dict
                    or operation not in {"SUBMIT", "REPLACE"}
                    or confirmation.get("operation") != operation
                    or preview_record.get("command_key") != command_key
                    or confirmation.get("command_key") != command_key
                    or preview_record.get("account_id") != confirmation.get("account_id")
                    or confirm_request.get("command_key") != command_key
                    or confirm_request.get("expected_account_id") != preview_record.get("account_id")
                    or preview_record.get("ledger_version") != expected_version
                    or confirmation.get("ledger_version") != expected_version
                    or confirm_request.get("expected_ledger_version") != expected_version
                    or canonical(preview_record.get("daily_scope_binding")) != canonical(expected_binding)):
                return False
            response = preview_record.get("response")
            owner_plan = preview_record.get("owner_plan")
            if (type(response) is not dict
                    or response.get("status") != "PREVIEW_READY"
                    or response.get("account_id") != preview_record.get("account_id")
                    or response.get("ledger_version") != expected_version
                    or response.get("preview_id") != confirmation.get("preview_id")
                    or response.get("preview_digest") != confirmation.get("preview_digest")
                    or response.get("preview_id") != confirm_request.get("preview_id")
                    or response.get("preview_digest") != confirm_request.get("preview_digest")
                    or hashlib.sha256(canonical(owner_plan).encode("utf-8")).hexdigest()
                        != preview_record.get("owner_plan_digest")
                    or hashlib.sha256(canonical(preview_record).encode("utf-8")).hexdigest()
                        != confirmation.get("preview_plan_digest")
                    or hashlib.sha256(canonical(confirm_request).encode("utf-8")).hexdigest()
                        != confirmation.get("request_digest")
                    or canonical(confirmation.get("operation_call"))
                        != canonical(preview_record.get("operation_call"))
                    or canonical(confirmation.get("operation_request"))
                        != canonical(preview_record.get("operation_request"))):
                return False
            if operation == "SUBMIT":
                if (type(owner_plan) is not dict
                        or type(owner_plan.get("terms")) is not dict
                        or owner_plan.get("expected_version") != expected_version):
                    return False
            else:
                operation_request = preview_record.get("operation_request")
                operation_call = preview_record.get("operation_call")
                if (owner_plan is not None
                        or type(operation_request) is not dict
                        or set(operation_request) != {"action", "order_id", "terms"}
                        or operation_request.get("action") != "REPLACE"
                        or type(operation_request.get("terms")) is not dict
                        or type(operation_call) is not dict
                        or set(operation_call) != {"command_key", "order_id", "terms"}
                        or operation_call.get("command_key") != command_key
                        or operation_call.get("order_id") != operation_request.get("order_id")
                        or operation_call.get("terms") != operation_request.get("terms")):
                    return False

            if type(observation) is not dict:
                return False
            proof = observation.get("proof")
            expected_action = "ACCEPT" if operation == "SUBMIT" else "REPLACE"
            if (type(proof) is not _PendingDurabilityCommitProof
                    or proof._token is not _PENDING_DURABILITY_COMMIT_PROOF_TOKEN
                    or proof._ledger is not ledger
                    or proof._profile_lease is not profile_lease
                    or proof._thread_id != get_ident()
                    or proof._stage != "PENDING"
                    or proof._active is not False):
                return False
            ledger_key = (
                "manual-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()
                if operation == "SUBMIT" else command_key
            )
            if (observation.get("key") != ledger_key or proof._key != ledger_key
                    or proof._action != expected_action
                    or proof._expected_version != expected_version
                    or proof._command_version != expected_version + 1):
                return False
            request = observation.get("request")
            result = observation.get("result")
            before_state = observation.get("before_state")
            before_book = observation.get("before_book")
            current_state = observation.get("current_state")
            original_context = getattr(view, "account_context", None)
            if (type(request) is not dict or set(request) != {"payload", "expected_version"}
                    or request.get("expected_version") != expected_version
                    or type(request.get("payload")) is not dict
                    or request["payload"].get("action") != expected_action
                    or type(result) is not dict
                    or result.get("state") != "ACCEPTED"
                    or result.get("timing_status") != "VERIFIED"
                    or result.get("version") != expected_version + 1
                    or type(before_state) is not dict or type(current_state) is not dict
                    or type(before_book) is not dict or type(pending_snapshot) is not dict
                    or type(original_context) is not DailyScopeAccountContext
                    or before_state.get("version") != expected_version
                    or before_state.get("account_id") != preview_record.get("account_id")
                    or current_state.get("version") != expected_version + 1
                    or original_context.ledger_version != expected_version
                    or original_context.ledger_state_digest
                        != hashlib.sha256(canonical(before_book).encode("utf-8")).hexdigest()
                    or before_book.get("version") != expected_version
                    or pending_snapshot.get("version") != expected_version + 1
                    or pending_snapshot.get("account_id") != preview_record.get("account_id")
                    or (pending_snapshot.get("version"),
                        ledger._pending_durability_anchor(pending_snapshot)) != proof._after_anchor):
                return False
            order_id = "O-" + hashlib.sha256(ledger_key.encode("utf-8")).hexdigest()[:24]
            before_orders, current_orders = before_state.get("orders"), current_state.get("orders")
            if operation == "SUBMIT":
                if (request["payload"].get("terms") != owner_plan["terms"]
                        or set(request["payload"]) not in (
                            {"action", "terms"}, {"action", "terms", "risk_admission"},
                        )
                        or result.get("order_id") != order_id
                        or type(before_orders) is not dict or type(current_orders) is not dict
                        or order_id in before_orders
                        or set(current_orders) != set(before_orders) | {order_id}
                        or any(canonical(current_orders.get(key)) != canonical(value)
                               for key, value in before_orders.items())):
                    return False
                accepted_order = current_orders.get(order_id)
                if (type(accepted_order) is not dict
                        or accepted_order.get("state") != "ACCEPTED"
                        or accepted_order.get("terms") != owner_plan["terms"]):
                    return False
            elif not _RuntimeQualificationOwner._manual_pending_replace_delta_matches(
                    application=application, preview_record=preview_record,
                    command_key=command_key, ledger_key=ledger_key, request=request,
                    result=result, before_state=before_state, current_state=current_state):
                return False
            for field in (
                    "account_id", "cash", "initial_cash", "lots", "realized_pnl",
                    "policy_bindings", "calendar_bindings", "origin", "new_enabled",
                    "read_enabled", "tail_enabled", "hard_lock"):
                if before_state.get(field) != current_state.get(field):
                    return False
            fence.pending_durability_observation = observation
            fence.pending_snapshot = pending_snapshot
            return True
        except Exception:
            return False

    def assert_personal_manual_order_admission(
        self, *, resources, application, profile_lease, execution_policy,
        _manual_scope_fence=None,
    ):
        """Check current manual owners locally; return this owner, never a permit.

        Quote/listing admission and frozen-preview financial fences remain on
        the original manual source view and Coordinator/Ledger path.
        """
        from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata
        from aq_next.paper_session import PaperSessionStore
        from aq_next.paper_runtime_resources import WindowsNtpClock
        from aq_next.runtime import ApplicationRuntime

        self._daily_execution_consumers_binding(
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        with self._lock:
            if (self._retired or self._revoked or application._closed or application._closing
                    or resources._issued_runtime_qualification_owner() is not self):
                raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REVOKED")
            generation = self._generation
        check = self._resource_bindings["personal_research_policy_assert_current"]
        if not callable(check):
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REQUIRED")
        if (any(getattr(resources, name) is not expected for name, expected in self._resource_bindings.items())
                or check() != research_policy_metadata(PERSONAL_LOCAL_RESEARCH)):
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REVOKED")
        control = self._personal_manual_control(application)
        configuration = _read_bound_configuration(self._profile, self._configuration_json)
        runtime, scheduler = application._runtime, application._scheduler
        session = runtime._session_store
        if (type(session) is not PaperSessionStore or session._profile_lease is not profile_lease
                or execution_policy.policy_id != configuration["policy_id"]
                or policy_binding_digest(execution_policy.manifest()) != configuration["policy_digest"]):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH")
        ApplicationRuntime._assert_runtime_active(runtime)
        ApplicationRuntime._assert_emergency_stop_clear(runtime)
        metadata, _rows = PaperSessionStore.load(session)
        state, status = runtime._ledger.snapshot(), scheduler.status()
        pending_state = state.get("timing_pending") != [] or "pending_commit" in state
        if _manual_scope_fence is not None:
            _manual_scope_fence.pending_durability_observation = None
            _manual_scope_fence.pending_snapshot = None
        if (type(runtime._ledger) is not PaperLedgerStore
                or getattr(PaperLedgerStore, "_current_pending_durability_observation", None)
                    is not _LEDGER_PENDING_DURABILITY_OBSERVER):
            raise PaperRuntimeQualificationError("PERSONAL_MANUAL_ORDER_PENDING_COMMIT_UNVERIFIED")
        try:
            pending_observation = _LEDGER_PENDING_DURABILITY_OBSERVER(runtime._ledger)
        except Exception:
            raise PaperRuntimeQualificationError(
                "PERSONAL_MANUAL_ORDER_PENDING_COMMIT_UNVERIFIED",
            ) from None
        pending_present = pending_state or pending_observation is not None
        pending_matches = False
        if pending_present and _manual_scope_fence is not None:
            pending_matches = self._manual_pending_scope_matches(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                ledger=runtime._ledger,
                view=getattr(_manual_scope_fence, "view", None),
                fence=_manual_scope_fence,
                observation=pending_observation, pending_snapshot=state,
            )
        if (metadata != runtime._session_metadata
                or metadata.get("account_id") != configuration["account_id"]
                or metadata.get("configuration_digest") != configuration["digest"]
                or runtime._ledger.policies.get(execution_policy.policy_id) is not execution_policy
                or state.get("policy_bindings", {}).get(execution_policy.policy_id)
                    != _canonical(execution_policy.manifest())):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH")
        if (status.get("plan_state") != "ACTIVE" or status.get("process_state") != "RUNNING"
                or state.get("read_enabled") is not True or state.get("new_enabled") is not True
                or state.get("hard_lock") is not False
                or (pending_present and not pending_matches)
                or application._host_recovery_pending()
                or getattr(application, "_risk_recovery_error", None)
                or getattr(application, "_close_research_quiesced", False)):
            raise PaperRuntimeQualificationError("PERSONAL_MANUAL_ORDER_CONTROL_NOT_ACTIVE")
        clock = resources.ledger_clock
        clock_generation = getattr(clock, "calibration_generation", None)
        with self._lock:
            if type(clock_generation) is not int or clock_generation < max(1, self._manual_clock_generation):
                raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_CHANGED")
        reading, source = self._original_clock_reading(configuration=configuration, strict_daily=True)
        if (getattr_static(WindowsNtpClock, "status") is not self._scope_clock_status
                or "status" in vars(clock)):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY")
        clock_status = self._scope_clock_status(clock)
        if (clock.calibration_generation != clock_generation or clock.provider_id != source.provider_id
                or clock_status.get("trusted") is not True or clock_status.get("provider") != source.provider_id
                or not timedelta(0) <= reading.upper - reading.lower <= timedelta(
                    seconds=application._spec.schedule.max_clock_uncertainty_seconds)):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY")
        # Recheck the saved source revision and operator epoch after local reads.
        if (check() != research_policy_metadata(PERSONAL_LOCAL_RESEARCH)
                or control != self._personal_manual_control(application)):
            raise PaperRuntimeQualificationError("PERSONAL_MANUAL_ORDER_CONTROL_CHANGED")
        with self._lock:
            if self._retired or self._revoked or generation != self._generation:
                raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REVOKED")
            if clock_generation < self._manual_clock_generation:
                raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_CHANGED")
            self._manual_clock_generation = clock_generation
        return self

    def _manual_qualification_binding(self, *, resources, application, profile_lease, execution_policy):
        # Select from the original saved source policy, never a caller flag.
        if self._resource_bindings["personal_research_policy_assert_current"] is not None:
            self.assert_personal_manual_order_admission(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            gate_identity, epoch, ticket_identity = self._personal_manual_control(application)
            return "manual_personal_owner", {
                "owner_identity": id(self), "owner_generation": self._generation,
                "control_gate_identity": gate_identity, "control_epoch": epoch,
                "intervention_ticket_identity": ticket_identity,
                "clock_identity": id(resources.ledger_clock),
                "clock_binding_id": json.loads(self._configuration_json)["clock_binding_id"],
                "clock_provider_id": resources.ledger_clock.provider_id,
            }
        capability = self._assert_manual_qualification_state(application)
        return "manual_root_qualification", {
            "generation": capability._generation,
            "qualification_id": capability._qualification_id,
            "binding_digest": capability._binding_digest,
            "evidence_digest": capability._evidence_digest,
        }

    def daily_manual_resources_scope_digest(
        self, *, resources, application, profile_lease, execution_policy,
    ) -> str:
        """Bind manual data to its current original strict or personal owner."""
        try:
            view, manual_binding = self._current_daily_read_view(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                allow_manual=True, return_manual_binding=True,
            )
            if view.purpose != "MANUAL_NEW_ORDER":
                raise ValueError("manual new-order view required")
            return self._resources_scope_digest(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                daily_read_view=view, daily_manual=True,
                initial_manual_binding=manual_binding,
            )
        except PaperRuntimeQualificationError:
            raise
        except Exception:
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_MANUAL_RESOURCES_SCOPE_INVALID",
            ) from None

    def _assert_manual_qualification_state(self, application):
        capability = getattr(application, "_runtime_qualified_capability", None)
        with self._lock:
            if (
                self._retired or self._revoked
                or type(capability) is not PaperRuntimeQualifiedCapability
                or capability is not self._published
                or capability._generation != self._generation
            ):
                raise PaperRuntimeQualificationError(
                    "PAPER_RUNTIME_QUALIFICATION_REQUIRED",
                )
        return capability

    def _current_daily_read_view(
        self, *, resources, application, profile_lease, execution_policy,
        expected=None, allow_manual=False, return_manual_binding=False,
    ):
        from aq_next.daily_scope_source import (
            _DailyScopeSourceView, _ROOT_BINDING, current_daily_scope_source_view,
        )
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        try:
            if (
                not self._daily
                or type(self) is not _RuntimeQualificationOwner
                or type(resources) is not PaperRuntimeResources
                or type(application) is not PaperApplication
                or type(profile_lease) is not ProfileLease
                or type(execution_policy) is not PaperDefaultPolicy
                or type(self._execution_market_owner) is not ObservedPaperMarketData
                or _RuntimeQualificationOwner._daily_execution_consumers_binding is not _ROOT_BINDING
            ):
                raise ValueError("daily read root type")
            _quote, market = _ROOT_BINDING(
                self, resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            if (
                market is not self._execution_market_owner
                or resources.snapshot_resolver is not self._resource_bindings["snapshot_resolver"]
                or getattr(resources.snapshot_resolver, "__self__", None) is not market
                or getattr(resources.snapshot_resolver, "__func__", None)
                    is not ObservedPaperMarketData.snapshot
            ):
                raise ValueError("daily read market owner")
            view = current_daily_scope_source_view(market)
            if (
                type(view) is not _DailyScopeSourceView
                or (expected is not None and view is not expected)
                or view.owner is not market
                or view.resources is not resources
                or view.application is not application
                or view.task is not None
                or view.purpose not in (
                    {"MANUAL_NEW_ORDER"} if allow_manual
                    else {"ACCOUNT_OBSERVATION", "COMMITTED_ORDER"}
                )
                or type(view.spec) is not type(application._spec)
                or view.spec.account_id != application._spec.account_id
                or view.spec.account_configuration_digest
                    != application._spec.account_configuration_digest
                or type(view.spec.policy) is not PaperDefaultPolicy
                or type(view.spec.symbols) is not tuple
                or not view.spec.symbols
                or type(view.read_symbols) is not tuple
                or not view.read_symbols
                or any(type(symbol) is not str or not symbol for symbol in view.read_symbols)
                or len(set(view.read_symbols)) != len(view.read_symbols)
            ):
                raise ValueError("current daily read data view")
            if view.purpose in {"ACCOUNT_OBSERVATION", "MANUAL_NEW_ORDER"}:
                from aq_next.daily_scope_account import DailyScopeAccountContext

                if type(view.account_context) is not DailyScopeAccountContext:
                    raise ValueError("account observation context")
            manual_binding = None
            if view.purpose == "MANUAL_NEW_ORDER":
                manual_binding = self._manual_qualification_binding(
                    resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                )
            if return_manual_binding:
                if view.purpose != "MANUAL_NEW_ORDER" or manual_binding is None:
                    raise ValueError("manual binding requires current manual view")
            # Held symbols outside the business universe use the original
            # SOURCE scope bound, independently of model probe universe size.
            ObservedPaperMarketData._qualification_scope_symbols(market, view.read_symbols)
            return (view, manual_binding) if return_manual_binding else view
        except PaperRuntimeQualificationError:
            raise
        except Exception:
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_MANUAL_RESOURCES_SCOPE_INVALID" if allow_manual
                else "PAPER_DAILY_READ_RESOURCES_SCOPE_INVALID",
            ) from None

    @staticmethod
    def _daily_read_view_binding(view):
        from aq_next.daily_scope_account import DailyScopeAccountContext

        spec = view.spec
        policy_manifest = spec.policy.manifest()
        schedule = spec.schedule
        account_context = view.account_context
        account_observation = None
        if type(account_context) is DailyScopeAccountContext:
            account_observation = {
                "scope_id": account_context.scope.scope_id,
                "observation_trading_day": account_context.observation_trading_day,
                "reference_trading_day": account_context.reference_trading_day,
                "closing": account_context.closing,
                "read_symbols": list(account_context.read_symbols),
                "held_instrument_ids": list(account_context.held_instrument_ids),
                "ledger_version": account_context.ledger_version,
                "ledger_state_digest": account_context.ledger_state_digest,
                "scheduler_head": list(account_context.scheduler_head),
            }
            # Each private view re-proves its actual clock interval. A static
            # field-use scope stays reusable during the same book/reference
            # state while risk/fact consumers capture their own fresh reading.
        elif view.purpose == "ACCOUNT_OBSERVATION":
            raise ValueError("account observation context type")
        return {
            "purpose": view.purpose,
            "account_id": spec.account_id,
            "root_configuration_digest": spec.account_configuration_digest,
            "data_policy_manifest": policy_manifest,
            "data_policy_digest": policy_binding_digest(policy_manifest),
            "calendar_id": spec.calendar_id,
            "calendar_days": list(spec.calendar_days),
            "daily_scope_binding_json": schedule.daily_scope_binding_json,
            "symbols": list(spec.symbols),
            "read_symbols": list(view.read_symbols),
            "account_observation": account_observation,
        }

    def _resources_scope_digest(
        self, *, resources, application, profile_lease, execution_policy,
        daily_read_view=None, daily_manual=False, initial_manual_binding=None,
    ) -> str:
        daily_read = daily_read_view is not None
        import os
        from aq_next.paper_application import PaperApplication

        if daily_manual and (
            not daily_read or getattr(daily_read_view, "purpose", None) != "MANUAL_NEW_ORDER"
            or type(initial_manual_binding) is not tuple
            or len(initial_manual_binding) != 2
            or type(initial_manual_binding[0]) is not str
            or type(initial_manual_binding[1]) is not dict
        ):
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_MANUAL_RESOURCES_SCOPE_INVALID",
            )

        if (
            type(application) is not PaperApplication
            or type(profile_lease) is not ProfileLease
            or type(execution_policy) is not PaperDefaultPolicy
            or getattr(application, "_runtime_qualification_resources", None) is not resources
            or getattr(application, "_profile_lease", None) is not profile_lease
            or getattr(application, "_spec", None) is None
            or getattr(application._spec, "policy", None) is not execution_policy
            or self._inference_qualification._application_ref is None
            or self._inference_qualification._application_ref() is not application
        ):
            raise PaperRuntimeQualificationError("PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID")
        try:
            profile_lease.assert_owner()
            if (
                profile_lease._pid != os.getpid()
                or profile_lease._fd < 0
                or profile_lease._close_generation is not None
                or profile_lease._close_state is not None
                or Path(profile_lease.profile_root).resolve(strict=True) != self._profile
                or profile_lease._root_identity is None
            ):
                raise ValueError("lease owner changed")
            lock_stat = os.fstat(profile_lease._fd)
            lock_identity = (lock_stat.st_dev, lock_stat.st_ino)
            configuration = _read_bound_configuration(self._profile, self._configuration_json)
            manifest = execution_policy.manifest()
            policy_digest = policy_binding_digest(manifest)
            if (
                _canonical(manifest)
                != _canonical(configuration["daily_execution_bundle" if self._daily else "execution_bundle"]["policy_manifest"])
                or execution_policy.policy_id != configuration["policy_id"]
                or policy_digest != configuration["policy_digest"]
            ):
                raise ValueError("policy binding changed")
            runtime = getattr(application, "_runtime", None)
            session_store = getattr(runtime, "_session_store", None)
            if (
                runtime is None
                or session_store is None
                or getattr(session_store, "_profile_lease", None) is not profile_lease
            ):
                raise ValueError("runtime lease changed")
            with self._lock:
                if (
                    self._retired or self._resources_ref() is not resources
                    or (self._revoked and (not daily_read or daily_manual))
                ):
                    raise ValueError("resource owner retired")
                if daily_read and not self._daily:
                    raise ValueError("daily read requires original daily owner")
                owner_generation = self._generation
            manual_binding = initial_manual_binding if daily_manual else None
            lease_facts = {
                "profile_root": str(self._profile),
                "root_identity": list(profile_lease._root_identity),
                "resolved_root": profile_lease._resolved_root,
                "pid": profile_lease._pid,
                "nonce_identity": id(profile_lease._close_lease_nonce),
                "lock_identity": list(lock_identity),
                "close_generation_sequence": profile_lease._close_generation_sequence,
            }
            resource_fields = {
                name: id(value) for name, value in sorted(self._resource_bindings.items())
            }
            if any(
                getattr(resources, name, None) is not expected
                for name, expected in self._resource_bindings.items()
            ):
                raise ValueError("Resources field owner changed")
            body = {
                "schema": (
                    "AQN-PAPER-PERSONAL-MANUAL-NEW-ORDER-RESOURCES-SCOPE/1"
                    if manual_binding is not None and manual_binding[0] == "manual_personal_owner"
                    else "AQN-PAPER-DAILY-MANUAL-NEW-ORDER-RESOURCES-SCOPE/1" if daily_manual
                    else "AQN-PAPER-DAILY-READ-RESOURCES-SCOPE/1" if daily_read
                    else "AQN-PAPER-DAILY-SOURCE-RESOURCES-SCOPE/1" if self._daily
                    else "AQN-PAPER-PHASE-SELECTION-RESOURCES-SCOPE/1"
                ),
                "owner": self.binding(resources),
                "resources_identity": id(resources),
                "resource_fields": resource_fields,
                "configuration_digest": configuration["digest"],
                "policy_digest": policy_digest,
                "lease": lease_facts,
            }
            source_use_epoch = None
            if self._daily:
                source_use_epoch = self._daily_source_use_epoch()
                body["source_use_epoch"] = source_use_epoch
                if daily_read:
                    body["daily_read_view"] = self._daily_read_view_binding(daily_read_view)
                if daily_manual:
                    body[manual_binding[0]] = manual_binding[1]
            else:
                body["qualification_owner_generation"] = owner_generation
            result = digest(body)
            if daily_read:
                fresh_view = self._current_daily_read_view(
                    resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    expected=daily_read_view, allow_manual=daily_manual,
                    return_manual_binding=daily_manual,
                )
                if daily_manual:
                    _fresh_view, fresh_manual_binding = fresh_view
                    if manual_binding != fresh_manual_binding:
                        raise ValueError("manual owner changed during scope read")
                if source_use_epoch != self._daily_source_use_epoch():
                    raise ValueError("daily source use changed during scope read")
            return result
        except PaperRuntimeQualificationError:
            raise
        except Exception:
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_MANUAL_RESOURCES_SCOPE_INVALID" if daily_manual
                else "PAPER_DAILY_READ_RESOURCES_SCOPE_INVALID" if daily_read
                else "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID",
            ) from None

    def revoke(self) -> None:
        with self._lock:
            self._generation += 1
            self._source_use_generation += 1
            self._published = None
            self._revoked = True
            self._inference_qualification.invalidate_active(clear_receipt=True)
        self._retire_historical_replay_owner()

    def retire(self) -> None:
        with self._lock:
            self._retired = True
        self.revoke()

    def _binding_digest(self, configuration: Mapping[str, Any]) -> str:
        body = {
            "schema": QUALIFICATION_SCHEMA,
            "configuration": configuration,
            "profile_identity": str(self._profile),
        }
        if self._daily:
            body["daily_execution_bundle"] = configuration["daily_execution_bundle"]
        else:
            body.update(
                execution_bundle=configuration["execution_bundle"],
                phase_execution_binding=configuration["phase_execution_binding"],
            )
        return digest(body)

    def _collect(
        self, *, resources, lease: ProfileLease, execution_policy: PaperDefaultPolicy,
        include_model_inference: bool = True, _personal_admission_only: bool = False,
    ) -> tuple[RuntimeQualificationDependency, ...]:
        """Revalidate each original owner without performing transport/probes."""
        from aq_next.paper_runtime_resources import WindowsNtpClock, _resolve_clock_source

        if type(_personal_admission_only) is not bool or (
            _personal_admission_only and (self._daily is not True or include_model_inference is not False)
        ):
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_PURPOSE_INVALID")
        configuration = json.loads(self._configuration_json)
        rows: list[RuntimeQualificationDependency] = []
        try:
            _read_bound_configuration(self._profile, self._configuration_json)
            rows.append(_verified("configuration", configuration))
        except Exception:
            rows.append(_missing("configuration", "PAPER_CONFIG6_RECOVERY_BINDING_INVALID", invalid=True))
        rows.append(_verified("profile_lease", {
            "configuration_digest": configuration["digest"],
            "root_identity": list(lease._root_identity),
        }))
        changed = [
            name for name, expected in self._resource_bindings.items()
            if getattr(resources, name) is not expected
        ]
        if changed:
            rows.append(_missing("resources", "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CHANGED", invalid=True))

        state = None
        local_code = None
        try:
            state, pending = _read_only_owner_state(
                self._profile / "paper.sqlite3", _read_account_qualification_state,
                profile_lease=lease,
            )
            rows.append(_account_authority_dependency(state, pending))
        except sqlite3.OperationalError:
            local_code = "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY"
        except Exception as exc:
            code = getattr(exc, "code", None)
            local_code = code if code in {
                "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY", "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_CHANGED",
            } else "PAPER_RUNTIME_QUALIFICATION_ACCOUNT_STATE_INVALID"
        if local_code is not None:
            rows.append(_missing("account.authority", local_code, invalid=local_code.endswith("STATE_INVALID")))

        manifest = configuration["daily_execution_bundle" if self._daily else "execution_bundle"]["policy_manifest"]
        policy_ok = type(execution_policy) is PaperDefaultPolicy
        if policy_ok:
            try:
                policy_ok = (
                    _canonical(execution_policy.manifest()) == _canonical(manifest)
                    and execution_policy.policy_id == configuration["policy_id"]
                    and policy_binding_digest(execution_policy.manifest()) == configuration["policy_digest"]
                )
            except Exception:
                policy_ok = False
        if not policy_ok:
            rows.append(_missing("execution_policy", "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH", invalid=True))
        elif state is None:
            rows.append(_missing("execution_policy", local_code or "PAPER_RUNTIME_QUALIFICATION_ACCOUNT_STATE_INVALID"))
        else:
            try:
                bindings = state.get("policy_bindings") or {}
                calendars = state.get("calendar_bindings") or {}
                if not bindings and not calendars:
                    rows.append(_missing("execution_policy", "PAPER_POLICY_BINDING_NOT_READY"))
                elif not self._daily and (
                    len(bindings) != 1 or len(calendars) != 1
                    or _canonical(json.loads(bindings[configuration["policy_id"]])) != _canonical(manifest)
                    or tuple(calendars[configuration["calendar_id"]]) != tuple(configuration["schedule"]["trading_days"])
                    or state.get("account_id") != configuration["account_id"]
                    or state.get("initial_cash") != configuration["initial_cash"]
                    or state.get("account_type", "PAPER_CASH") == "PAPER_CREDIT"
                ):
                    rows.append(_missing("execution_policy", "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH", invalid=True))
                elif self._daily and (
                    type(bindings) is not dict
                    or type(calendars) is not dict
                    or configuration["policy_id"] not in bindings
                    or configuration["calendar_id"] not in calendars
                    or _canonical(json.loads(bindings[configuration["policy_id"]])) != _canonical(manifest)
                    or tuple(calendars[configuration["calendar_id"]]) != tuple(configuration["schedule"]["trading_days"])
                    or state.get("account_id") != configuration["account_id"]
                    or state.get("initial_cash") != configuration["initial_cash"]
                    or state.get("account_type", "PAPER_CASH") == "PAPER_CREDIT"
                ):
                    rows.append(_missing("execution_policy", "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH", invalid=True))
                else:
                    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

                    if self._daily:
                        for policy_id, raw_manifest in bindings.items():
                            if type(policy_id) is not str or not policy_id or type(raw_manifest) is not str:
                                raise ValueError("invalid bound policy")
                            parsed = json.loads(raw_manifest)
                            if _canonical(parsed) != raw_manifest:
                                raise ValueError("noncanonical bound policy")
                            restored = paper_default_policy_from_manifest(parsed)
                            if (
                                restored.policy_id != policy_id
                                or _canonical(restored.manifest()) != raw_manifest
                            ):
                                raise ValueError("bound policy roundtrip mismatch")
                        for calendar_id, days in calendars.items():
                            if (
                                type(calendar_id) is not str or not calendar_id
                                or type(days) is not list or not days
                                or any(type(day) is not str for day in days)
                                or tuple(sorted(set(days))) != tuple(days)
                            ):
                                raise ValueError("invalid bound calendar")
                            for day in days:
                                if date.fromisoformat(day).isoformat() != day:
                                    raise ValueError("noncanonical bound calendar day")
                    rows.append(_verified("execution_policy", {
                        "policy_manifest": manifest, "calendar_bindings": calendars,
                        "account_id": configuration["account_id"],
                    }))
            except sqlite3.OperationalError:
                rows.append(_missing("execution_policy", "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY"))
            except Exception as exc:
                if getattr(exc, "code", None) in {
                    "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY", "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_CHANGED",
                }:
                    rows.append(_missing("execution_policy", exc.code))
                else:
                    rows.append(_missing("execution_policy", "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH", invalid=True))

        reading = None
        try:
            reading, source = self._original_clock_reading(configuration=configuration)
            # Moving reading bounds are not the durable source identity.
            rows.append(_verified("trusted_clock", {"binding_id": source.binding_id, "provider_id": source.provider_id}))
        except Exception as exc:
            code = getattr(exc, "code", None)
            allowed = {
                "PAPER_TRUSTED_CLOCK_STALE", "PAPER_TRUSTED_CLOCK_ROLLBACK",
                "PAPER_TRUSTED_CLOCK_REALIGNING", "PAPER_TRUSTED_CLOCK_REFRESHING",
                "PAPER_TRUSTED_CLOCK_SAMPLE_INVALID",
            }
            rows.append(_missing("trusted_clock", code if code in allowed else "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"))

        rows.extend(self._route_dependencies(configuration, reading, profile_lease=lease))
        application = (
            self._inference_qualification._application_ref()
            if self._inference_qualification._application_ref is not None else None
        )
        runtime = getattr(application, "_runtime", None)
        try:
            self.execution_consumers_binding(
                resources=resources, application=application, profile_lease=lease,
                execution_policy=execution_policy,
            )
            rows.append(_verified("execution.consumers", {
                "contract": "AQN-PAPER-EXECUTION-CONSUMERS/1",
                "configuration_digest": configuration["digest"],
                "policy_digest": configuration["policy_digest"],
            }))
        except PaperRuntimeQualificationError as exc:
            rows.append(_missing("execution.consumers", exc.code, invalid=True))
            # The first-inference preflight already requires the original
            # resources key. A broken consumer binding must stop before that
            # probe as well as before final runtime publication.
            rows.append(_missing("resources", exc.code, invalid=True))
        if _personal_admission_only:
            # The original personal preflight excludes every projection below.
            # Task field/NEWS evidence is still validated at its own live gates.
            # Do not use this subset for strict qualification or public status.
            return tuple(rows)
        rows.extend(self._inference_qualification.source_dependencies(
            resources=resources, runtime=runtime, application=application,
            profile_lease=lease, execution_policy=execution_policy,
        ))
        if include_model_inference:
            inference = self._inference_qualification.dependency(
                resources=resources, profile_lease=lease, execution_policy=execution_policy,
            )
            rows.append(inference)
            requires_news = configuration["strategy_version"] != MARKET_PAPER_STRATEGY
            if inference.state == "VERIFIED":
                receipt_facts = {
                    "task_id": inference.evidence_digest,
                    "source": "SAME_RUN_INFERENCE_QUALIFICATION_RECEIPT",
                }
                rows.append(_verified("market.pit", receipt_facts))
                if requires_news:
                    rows.append(_verified("news.coverage", receipt_facts))
            else:
                rows.append(_missing("market.pit", "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED"))
                if requires_news:
                    registry = self._resource_bindings["equity_disclosure_registry"]
                    from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry

                    news_code = (
                        "PAPER_NEWS_SOURCE_NOT_READY"
                        if type(registry) is not EquityDisclosureProviderRegistry or not registry.provider_contract_ids
                        else "PAPER_CONFIG6_NEWS_COVERAGE_NOT_QUALIFIED"
                    )
                    rows.append(_missing("news.coverage", news_code))
        if self._daily:
            rows.extend(self._daily_source_dependencies(
                resources=resources, application=application, profile_lease=lease,
                execution_policy=execution_policy,
            ))
        else:
            rows.extend(_phase_runtime_dependencies(
                resources=resources, application=application, profile_lease=lease,
                execution_policy=execution_policy, configuration=configuration,
                manifest=manifest,
            ))
        if configuration.get("universe_mode") == "ALL_MARKET":
            rows.append(_runtime_scope_dependency(
                resources=resources, application=application, profile_lease=lease,
                execution_policy=execution_policy, configuration=configuration,
                issue_rights=False,
            ))
        elif self._resource_bindings["research_team_runner_factory"] is None:
            rows.append(_missing("research.scope", "PAPER_CONFIG6_TEAM_FACTORY_NOT_READY"))
        else:
            rows.append(_verified("research.scope", {"universe_mode": "SELF_SELECTED", "symbols": configuration["symbols"]}))
        rows.append(_valuation_dependency(
            resources=resources, application=application, configuration=configuration,
            ledger_state=state, reading=reading,
        ))
        return tuple(rows)

    def _route_dependencies(
        self, configuration: Mapping[str, Any], reading: ClockReading | None, *,
        profile_lease: ProfileLease | None = None,
    ) -> tuple[RuntimeQualificationDependency, ...]:
        from aq_next.providers.budgeted import BudgetKind, BudgetedModelClient, BudgetStore
        from aq_next.providers.configured_model import (
            _role_client_credential_binding_code,
            public_connection_digest,
        )
        from aq_next.research.team_factory import PaperTeamRunnerFactory
        from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry
        from aq_next.research.team_capacity import TeamCapacityOwner, TeamCapacityRouteStatus

        factory = self._resource_bindings["research_team_runner_factory"]
        exact_factory = type(factory) is PaperTeamRunnerFactory
        clients = factory._route_clients if exact_factory else {}
        capacity_registry = factory._capacity_registry if exact_factory else None
        shared_store = None
        writer_stores = []
        required_routes = 0
        rows = []
        # Read through the original Lease-custodied grant verifier, without
        # initializing a Store, using a client connection, or consuming usage.
        grant_result = None
        grant_code = "PAPER_MODEL_GRANT_MISSING"
        grant_path = self._profile / "model-budget.sqlite3"
        try:
            if grant_path.exists():
                # The Config6 cold graph is bound to a checkpointed main file;
                # an unresolved WAL/journal remains UNKNOWN, never active.
                if any(Path(str(grant_path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm")):
                    grant_code = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                else:
                    verifier = BudgetStore.acquire_config6_owner(
                        grant_path, profile_lease=profile_lease,
                    )
                    grant_result = _read_only_owner_state(
                        grant_path,
                        lambda connection: verifier._verify_integrity(connection, configuration["model_grant_id"]),
                        profile_lease=profile_lease,
                        checkpointed=True,
                    )
                    grant_code = None if grant_result[1] else "PAPER_MODEL_GRANT_REVOKED"
                    grant = grant_result[0]
                    if (
                        grant.grant_id != configuration["model_grant_id"]
                        or grant.grant_version != configuration["model_grant_version"]
                        or grant.account_id != configuration["model_account_id"]
                        or grant.kind is not BudgetKind.MODEL
                    ):
                        grant_code = "PAPER_MODEL_BUDGET_BINDING_MISMATCH"
        except sqlite3.OperationalError:
            grant_code = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
        except Exception as exc:
            code = getattr(exc, "code", None)
            grant_code = (
                "PAPER_MODEL_GRANT_MISSING" if code == "GRANT_NOT_FOUND"
                else "PAPER_MODEL_GRANT_STATE_UNKNOWN" if code in {
                    "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_BUSY", "PAPER_RUNTIME_QUALIFICATION_LOCAL_STATE_CHANGED",
                } else "PAPER_MODEL_BUDGET_CORRUPT"
            )
        grant_identity = (
            configuration["model_grant_id"], configuration["model_grant_version"],
            configuration["model_account_id"], BudgetKind.MODEL,
        )
        role_ids = model_roles_for_strategy(configuration["strategy_version"])
        for role in configuration["team_role_routes"]:
            if role["role_id"] not in role_ids:
                continue
            for index, route in enumerate((role["primary"], *role["fallbacks"])):
                required_routes += 1
                key = "model.route." + role["role_id"] + (".primary" if index == 0 else f".fallback{index}")
                route_digest = digest(route)
                client = clients.get(route_digest)
                capacity = route["capacity"]
                client_ok = type(client) is BudgetedModelClient
                credential_code = None
                if client_ok:
                    try:
                        client_ok = (
                            client.model_id == route["requested_model_id"]
                            and client.provider_id == route["provider_id"]
                            and client.endpoint_identity.rstrip("/") == route["endpoint_identity"].rstrip("/")
                            and client.protocol == route["protocol"] and client.deployment == route["deployment"]
                            and client.credential_ref == route["credential_ref"]
                            and public_connection_digest(
                                provider_id=client.provider_id, endpoint=client.endpoint_identity,
                                protocol=client.protocol, deployment=client.deployment,
                                credential_ref=client.credential_ref,
                            ) == route["public_connection_digest"]
                            and dict(client.request_options) == route["request_options"]
                            and client.timeout_seconds == float(route["timeout_seconds"])
                            and client.max_input_bytes == capacity["max_input_bytes"]
                            and client.max_output_tokens == capacity["output_tokens"]
                            and client.max_response_bytes == capacity["max_response_bytes"]
                            and client._enforce_budget is False
                        )
                    except Exception:
                        client_ok = False
                if client_ok:
                    credential_code = (
                        _role_client_credential_binding_code(client, profile_lease=profile_lease)
                        if profile_lease is not None else None
                    )
                    personal_assert = self._resource_bindings["personal_research_policy_assert_current"]
                    dispatch_guard = self._resource_bindings["personal_research_dispatch_guard"]
                    if personal_assert is not None:
                        policy_code = "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
                        try:
                            if (callable(dispatch_guard)
                                    and factory._personal_research_dispatch_guard is dispatch_guard):
                                # No request is issued during this static
                                # inspection. Task/binding IDs do not yet exist.
                                policy_code = dispatch_guard(MappingProxyType({
                                    "account_id": configuration["account_id"],
                                    "configuration_digest": configuration["digest"],
                                    "binding_hash": None, "request_id": None,
                                    "role_id": role["role_id"], "route_digest": route_digest,
                                    "phase": "PREFLIGHT", "provider_id": client.provider_id,
                                    "endpoint_identity": client.endpoint_identity,
                                    "protocol": client.protocol, "deployment": client.deployment,
                                    "requested_model_id": client.model_id,
                                    "public_connection_digest": route["public_connection_digest"],
                                }))
                        except Exception:
                            policy_code = "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
                        rows.append(
                            _verified(key + ".personal_policy", {
                                "decision_id": "D041", "route_digest": route_digest,
                                "qualification": "PERSONAL_RESEARCH", "required_destination": "USER_CONFIGURED",
                            }) if policy_code is None else _missing(key + ".personal_policy", policy_code)
                        )
                    writer_stores.append(client.budget_store)
                    if credential_code is None:
                        rows.append(_verified(key + ".client", {"route_digest": route_digest}))
                    else:
                        rows.append(_missing(key + ".client", credential_code))
                    try:
                        if client.usage_grant_identity != grant_identity or client._enforce_budget is not False:
                            raise ValueError("ordinary MODEL policy mismatch")
                        if shared_store is None:
                            shared_store = client.budget_store
                        elif client.budget_store is not shared_store:
                            raise ValueError("separate grant owner")
                        if client.budget_store.path.resolve(strict=True) != grant_path.resolve(strict=True):
                            raise ValueError("foreign usage store")
                        if grant_code is not None or grant_result is None:
                            raise PaperRuntimeQualificationError(grant_code or "PAPER_MODEL_GRANT_NOT_READY")
                        grant = grant_result[0]
                        if (
                            grant.grant_id, grant.grant_version, grant.account_id, grant.kind
                        ) != grant_identity:
                            raise ValueError("grant identity changed")
                        rows.append(_verified(key + ".grant", {
                            "route_digest": route_digest,
                            "usage_grant": list(grant_identity[:3]), "kind": "MODEL", "limit_policy": "USAGE_ONLY",
                        }))
                    except Exception as exc:
                        candidate_code = getattr(exc, "code", None)
                        allowed_codes = {
                            "PAPER_MODEL_GRANT_REVOKED", "PAPER_MODEL_GRANT_MISSING",
                            "PAPER_MODEL_GRANT_STATE_UNKNOWN", "PAPER_MODEL_BUDGET_CORRUPT",
                        }
                        code = candidate_code if candidate_code in allowed_codes else "PAPER_MODEL_GRANT_NOT_READY"
                        rows.append(_missing(key + ".grant", code))
                else:
                    rows.append(_missing(key + ".client", "PAPER_MODEL_ROUTE_NOT_READY"))
                    rows.append(
                        _missing(key + ".grant", grant_code) if grant_code else _verified(
                            key + ".grant", {
                                "route_digest": route_digest, "usage_grant": list(grant_identity[:3]),
                                "kind": "MODEL", "limit_policy": "USAGE_ONLY",
                            },
                        )
                    )
                capacity_owner = (
                    capacity_registry.capacity_owner
                    if type(capacity_registry) is TrustedCapacityRegistry else None
                )
                basis = capacity["capacity_basis"]
                method = capacity["token_count_method"]
                bounded = capacity.get("admission_mode") == "BOUNDED"
                code = None
                owner_status = None
                if basis["kind"] == "CONSERVATIVE_UNKNOWN" and not bounded:
                    code = "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
                elif type(capacity_owner) is TeamCapacityOwner:
                    try:
                        owner_status = capacity_owner.inspect_route(
                            route, client,
                            configuration_digest=configuration["digest"],
                            grant_identity=grant_identity,
                        )
                    except Exception:
                        owner_status = None
                    if type(owner_status) is not TeamCapacityRouteStatus:
                        code = "PAPER_TEAM_CAPACITY_OWNER_STATUS_INVALID"
                    elif owner_status.route_digest != route_digest:
                        code = "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
                    elif owner_status.state != ("BOUNDED" if bounded else "VERIFIED"):
                        code = (
                            owner_status.code if type(owner_status.code) is str and owner_status.code
                            and owner_status.code not in {
                                "PAPER_TEAM_CAPACITY_VERIFIED", "PAPER_TEAM_CAPACITY_BOUNDED_REQUEST_POLICY",
                            } else "PAPER_TEAM_CAPACITY_OWNER_STATUS_INVALID"
                        )
                    elif bounded and owner_status.code != "PAPER_TEAM_CAPACITY_BOUNDED_REQUEST_POLICY":
                        code = "PAPER_TEAM_CAPACITY_OWNER_STATUS_INVALID"
                else:
                    # Constructor-injected registry rows remain useful in
                    # isolated Router fixtures; only the Resources-owned
                    # issuer can qualify the production route.
                    code = "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
                qualification = (
                    capacity_registry.qualification(route_digest)
                    if not bounded and type(capacity_registry) is TrustedCapacityRegistry else None
                )
                if code is None and not bounded and type(qualification) is not CapacityQualification:
                    code = "PAPER_TEAM_CAPACITY_NOT_QUALIFIED"
                elif code is None and not bounded and (
                    qualification.route_digest != route_digest
                    or qualification.capacity_basis_kind != basis["kind"]
                    or qualification.capacity_basis_source_ref != basis["source_ref"]
                    or qualification.capacity_basis_observed_at != basis["observed_at"]
                    or qualification.token_count_method_id != method["method_id"]
                    or qualification.token_count_source_ref != method["source_ref"]
                    or not callable(qualification.counter)
                ):
                    code = "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
                if code is None:
                    try:
                        observed_at = datetime.fromisoformat(basis["observed_at"])
                        if observed_at.tzinfo is None or reading is None or observed_at > reading.lower:
                            code = "PAPER_TEAM_CAPACITY_TIME_NOT_QUALIFIED"
                    except Exception:
                        code = "PAPER_TEAM_CAPACITY_TIME_NOT_QUALIFIED"
                if code is not None:
                    rows.append(_missing(key + ".capacity", code))
                else:
                    facts = {
                        "route_digest": route_digest,
                        "capacity": capacity,
                        "owner_generation": owner_status.owner_generation,
                        "revocation_generation": owner_status.revocation_generation,
                        "source_id": owner_status.source_id,
                    }
                    if bounded:
                        facts.update({
                            "qualification_kind": "BOUNDED_REQUEST_POLICY",
                            "owner_state": owner_status.state, "owner_code": owner_status.code,
                            "configuration_digest": configuration["digest"],
                            "usage_grant": list(grant_identity[:3]),
                            "timeout_seconds": route["timeout_seconds"],
                            "concurrency_limit": route["concurrency_limit"],
                        })
                        rows.append(RuntimeQualificationDependency(
                            key + ".capacity", "BOUNDED_REQUEST_POLICY", evidence_digest=digest(facts),
                        ))
                    else:
                        rows.append(_verified(key + ".capacity", facts))
        rows.append(_model_usage_writer_dependency(
            writer_stores, profile=self._profile, required_routes=required_routes,
        ))
        return tuple(rows)

    def bind_qualification_application(self, application) -> None:
        try:
            self._inference_qualification.bind_application(application)
        except Exception as exc:
            code = getattr(exc, "args", (None,))[0]
            raise PaperRuntimeQualificationError(
                code if type(code) is str else "PAPER_INFERENCE_QUALIFICATION_APPLICATION_INVALID",
            ) from None

    def inspect_personal_research_admission(
        self, *, resources, application, profile_lease, execution_policy,
    ):
        self.assert_resources(resources)
        return self._inference_qualification.inspect_personal_research_admission(
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )

    def prepare_personal_research_sources(
        self, *, resources, application, profile_lease, execution_policy,
        assert_current, assert_wait_current, instrument_ids, request_id, clock,
        deadline_monotonic, news_preparation=None,
    ):
        self.assert_resources(resources)
        return self._inference_qualification.prepare_personal_research_sources(
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, assert_current=assert_current,
            assert_wait_current=assert_wait_current, instrument_ids=instrument_ids,
            request_id=request_id, clock=clock, deadline_monotonic=deadline_monotonic,
            news_preparation=news_preparation,
        )

    def personal_research_task_context(
        self, *, resources, application, profile_lease, execution_policy, task, snapshot,
        evidence, evidence_refs, requested_instrument_ids, model_input_selections,
    ):
        self.assert_resources(resources)
        return self._inference_qualification.personal_research_task_context(
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, task=task, snapshot=snapshot,
            evidence=evidence, evidence_refs=evidence_refs,
            requested_instrument_ids=requested_instrument_ids, model_input_selections=model_input_selections,
        )

    def personal_completed_task_execution_context(
        self, *, resources, application, profile_lease, execution_policy,
        scheduled_task, result, snapshot,
    ):
        self.assert_resources(resources)
        return self._inference_qualification.personal_completed_task_execution_context(
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, scheduled_task=scheduled_task, result=result, snapshot=snapshot,
        )

    def current_personal_task_execution_capability(self, *, resources, application):
        self.assert_resources(resources)
        return self._inference_qualification.current_personal_task_execution_capability(
            resources=resources, application=application,
        )

    def revalidate_personal_task_execution(
        self, capability, *, resources, application, profile_lease, execution_policy, task_id=None, intent=None,
    ):
        self.assert_resources(resources)
        return self._inference_qualification.revalidate_personal_task_execution(
            capability, resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, task_id=task_id, intent=intent,
        )

    def qualify_model_inference(
        self, *, resources, application, profile_lease, execution_policy, command_key: str,
    ):
        self.assert_resources(resources)
        from aq_next._paper_model_qualification import InferenceQualificationProbeReport
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
        from aq_next.daily_scope_source import current_daily_scope_source_view

        market_owner = getattr(resources.snapshot_resolver, "__self__", None)
        view = current_daily_scope_source_view(market_owner)
        if view is not None and view.financial_only_execution_active:
            raise PaperRuntimeQualificationError("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")

        try:
            report = self._inference_qualification.qualify(
                resources=resources, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy, command_key=command_key,
            )
        except PaperRuntimeQualificationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeQualificationError(
                code if type(code) is str else "PAPER_INFERENCE_QUALIFICATION_NOT_READY",
            ) from None
        if type(report) is not InferenceQualificationProbeReport:
            raise PaperRuntimeQualificationError("PAPER_INFERENCE_QUALIFICATION_REPORT_INVALID")
        return report

    def daily_scope_execution_dependencies(
        self, *, resources, application, profile_lease, execution_policy,
        daily_scope_task,
    ):
        """Return current original-owner proof for one persisted daily task.

        The caller must already hold the original thread-local RESEARCH_TASK
        Source view. Source and model rows are revalidated for that exact
        task; Root receipts are never copied into its scope family.
        """
        from aq_next.daily_scope_source import (
            current_daily_scope_source_view,
        )
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources
        from aq_next.paper_scheduler import ScheduledPaperResearch
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.daily_scope_research_reads import DailyScopeResearchReadContext

        self.assert_resources(resources)
        runtime = getattr(application, "_runtime", None)
        scheduler = getattr(application, "_scheduler", None)
        view = current_daily_scope_source_view(
            getattr(resources.snapshot_resolver, "__self__", None),
        ) if type(resources) is PaperRuntimeResources else None
        if (
            not self._daily
            or type(application) is not PaperApplication
            or type(profile_lease) is not ProfileLease
            or type(daily_scope_task) is not ScheduledPaperResearch
            or type(execution_policy) is not PaperDefaultPolicy
            or execution_policy is not application._spec.policy
            or application._runtime_qualification_resources is not resources
            or application._profile_lease is not profile_lease
            or scheduler is None or scheduler._profile_lease is not profile_lease
            or runtime is None or runtime._emergency_control_owner is not scheduler
            or view is None or view.purpose != "RESEARCH_TASK"
            or view.resources is not resources or view.application is not application
            or view.task is not daily_scope_task
            or view.spec.schedule.daily_scope_binding_json
                != daily_scope_task.daily_scope_binding_json
            or not daily_scope_task.daily_scope_binding_json
            or type(view.research_read_context) is not DailyScopeResearchReadContext
        ):
            raise PaperRuntimeQualificationError(
                "PAPER_DAILY_SCOPE_EXECUTION_QUALIFICATION_OWNER_INVALID",
            )
        try:
            view.assert_current()
            read_context = view.research_read_context
            profile_lease.assert_owner()
            with profile_lease.operation():
                source_rows = self._inference_qualification.source_dependencies(
                    resources=resources, runtime=runtime, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                )
                inference_row = self._inference_qualification.dependency(
                    resources=resources, profile_lease=profile_lease,
                    execution_policy=execution_policy,
                )
                view.assert_current()
                if view.research_read_context != read_context:
                    raise PaperRuntimeQualificationError(
                        "DAILY_SCOPE_RESEARCH_READ_CHANGED",
                    )
                read_row = _verified(
                    "daily.scope.research_reads", read_context.binding(),
                )
        except PaperRuntimeQualificationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeQualificationError(
                code if type(code) is str
                else "PAPER_DAILY_SCOPE_EXECUTION_QUALIFICATION_INVALID",
            ) from None
        return (*source_rows, read_row, inference_row)

    def invalidate_model_inference_probe(self) -> None:
        self._inference_qualification.invalidate_active()

    def _checked_dependencies(self, *, resources, profile_lease, execution_policy):
        self.assert_resources(resources)
        with self._lock:
            if self._retired:
                return (_missing("resources", "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CLOSED"),)
        if type(profile_lease) is not ProfileLease:
            return (_missing("profile_lease", "PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID", invalid=True),)
        try:
            profile_lease.assert_owner()
            if profile_lease.profile_root.resolve(strict=True) != self._profile:
                return (_missing("profile_lease", "PAPER_RUNTIME_QUALIFICATION_LEASE_MISMATCH", invalid=True),)
            with profile_lease.operation():
                return self._collect(resources=resources, lease=profile_lease, execution_policy=execution_policy)
        except ProfileLeaseError as exc:
            code = exc.code if exc.code in {
                "PROFILE_LEASE_NOT_OWNER", "PROFILE_PATH_UNTRUSTED", "PROFILE_LEASE_CLOSE_BUSY", "PROFILE_SNAPSHOT_BUSY",
            } else "PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID"
            return (_missing("profile_lease", code, invalid=True),)
        except OSError:
            return (_missing("profile_lease", "PROFILE_PATH_UNTRUSTED", invalid=True),)

    def inspect(self, *, resources, profile_lease, execution_policy) -> PaperRuntimeQualificationReport:
        with self._lock:
            generation = self._generation
        rows = self._checked_dependencies(
            resources=resources, profile_lease=profile_lease, execution_policy=execution_policy,
        )
        configuration = json.loads(self._configuration_json)
        with self._lock:
            if generation != self._generation:
                rows += (_missing("qualification", "PAPER_RUNTIME_QUALIFICATION_GENERATION_CHANGED"),)
            if self._published is not None and (
                self._published._lease_ref() is not profile_lease
                or self._published._lease_nonce is not getattr(profile_lease, "_close_lease_nonce", None)
            ):
                rows += (_missing("profile_lease", "PAPER_RUNTIME_QUALIFICATION_LEASE_CHANGED"),)
            ready = all(_dependency_satisfied(row) for row in rows)
            preserve_published_clock_fact = (
                not ready and self._published is not None
                and not self._revoked
                and self._only_published_clock_is_transient(rows)
            )
            if not ready and self._published is not None and not preserve_published_clock_fact:
                self._generation += 1
                self._source_use_generation += 1
                self._published = None
                self._revoked = True
                self._retire_historical_replay_owner()
            state = (
                "QUALIFIED" if ready and self._published is not None
                else "READY_FOR_PUBLICATION" if ready
                else "REVOKED" if self._revoked else "NOT_READY"
            )
            return PaperRuntimeQualificationReport(
                state, configuration["account_id"], configuration["digest"],
                configuration["policy_digest"], self._binding_digest(configuration), self._generation, rows,
            )

    def inspect_preset(
        self, *, resources, application, profile_lease, execution_policy,
        preset_record: Mapping[str, Any],
    ) -> PaperPresetQualificationReport:
        """Reinspect existing authorities for one typed next-round preset.

        No runtime capability is published. The preset may change only the
        typed risk/scope/cadence fields; those remain subordinate to the
        currently bound App, Policy, Ledger, and resources. Risk changes use
        a deterministic new policy ID; activation still requires the original
        Application/Ledger owner to append that policy binding.
        """
        from aq_next.paper_account_config import (
            EXECUTABLE_PRESET_SCHEMA,
            PaperAccountConfigError,
            SCHEMA_V6,
            SCHEMA_V7,
            _parse_body,
            derive_executable_preset_configuration,
            executable_preset_digest,
            validate_executable_preset_policy_binding,
        )
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
        from aq_next.paper_application import require_issued_paper_application
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        with self._lock:
            base = json.loads(self._configuration_json)
        if (
            type(resources) is not PaperRuntimeResources
            or type(profile_lease) is not ProfileLease
            or not isinstance(preset_record, Mapping)
        ):
            raise PaperRuntimeQualificationError("PAPER_PRESET_OWNER_BINDING_INVALID")
        self.assert_resources(resources)
        try:
            app = require_issued_paper_application(application)
        except Exception as exc:
            raise PaperRuntimeQualificationError(
                getattr(exc, "code", "PAPER_PRESET_APPLICATION_OWNER_INVALID")
            ) from None
        if (
            app._profile_lease is not profile_lease
            or app._profile_dir.resolve(strict=True) != self._profile
            or app._runtime_qualification_resources is not resources
            or app._spec.policy is not execution_policy
            or app._spec.account_configuration_schema not in {SCHEMA_V6, SCHEMA_V7}
            or app._spec.account_configuration_schema != base.get("schema")
            or app._spec.account_id != base.get("account_id")
            or app._spec.account_configuration_digest != base.get("digest")
            or app._account_configuration_digest != base.get("digest")
        ):
            raise PaperRuntimeQualificationError("PAPER_PRESET_OWNER_BINDING_INVALID")

        preset_id = preset_record.get("preset_id")
        preset_version = preset_record.get("preset_version")
        preset_digest = preset_record.get("preset_digest")
        wrapper = preset_record.get("account_configuration")
        unsigned_fields = (
            "schema", "preset_id", "preset_version", "parent", "account_id",
            "strategy_version", "account_configuration",
        )
        if (
            type(preset_id) is not str or not preset_id
            or type(preset_version) is not int or preset_version < 1
            or type(preset_digest) is not str
            or type(wrapper) is not dict or set(wrapper) != {"schema", "digest", "body"}
            or type(wrapper.get("body")) is not dict
            or any(field not in preset_record for field in unsigned_fields)
            or preset_record.get("schema") != EXECUTABLE_PRESET_SCHEMA
        ):
            raise PaperRuntimeQualificationError("PAPER_PRESET_RECORD_INVALID")
        unsigned = {field: preset_record[field] for field in unsigned_fields}
        try:
            if executable_preset_digest(unsigned) != preset_digest:
                raise PaperRuntimeQualificationError("PAPER_PRESET_DIGEST_INVALID")
            target = _parse_body((_canonical(wrapper["body"]) + "\n").encode("utf-8"))
        except PaperRuntimeQualificationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not code.startswith("ACCOUNT_CONFIG_"):
                code = "PAPER_PRESET_CONFIGURATION_INVALID"
            raise PaperRuntimeQualificationError(code) from None
        if (
            wrapper.get("schema") != target.get("schema")
            or wrapper.get("digest") != target.get("digest")
            or preset_record.get("account_id") != target.get("account_id")
            or preset_record.get("strategy_version") != target.get("strategy_version")
            or target.get("account_id") != base.get("account_id")
            or target.get("schema") != base.get("schema")
        ):
            raise PaperRuntimeQualificationError("PAPER_PRESET_ACCOUNT_BINDING_INVALID")

        current = self.inspect(
            resources=resources, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )
        dependencies = list(current.dependencies)
        if (
            current.account_id != base.get("account_id")
            or current.configuration_digest != base.get("digest")
            or current.policy_digest != base.get("policy_digest")
            or current.binding_digest != self._binding_digest(base)
        ):
            dependencies.append(_missing(
                "preset.runtime_binding", "PAPER_PRESET_RUNTIME_BINDING_STALE", invalid=True,
            ))

        derivation_reason = None
        derivation_context = preset_record.get("_preset_derivation_context")
        try:
            if (
                type(derivation_context) is not dict
                or set(derivation_context) != {
                    "schema", "base_configuration", "lineage",
                }
                or derivation_context.get("schema") != "AQN-PAPER-PRESET-DERIVATION-CONTEXT/1"
                or type(derivation_context.get("base_configuration")) is not dict
                or type(derivation_context.get("lineage")) is not list
                or len(derivation_context["lineage"]) != preset_version
            ):
                raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_CONTEXT_INVALID")
            derivation_base = _parse_body((
                _canonical(derivation_context["base_configuration"]) + "\n"
            ).encode("utf-8"))
            if derivation_base != base:
                raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_BASE_STALE")
            prior_body = derivation_base
            prior_record = None
            derived_target_record = None
            policy_binding_chain = []
            for expected_version, entry in enumerate(derivation_context["lineage"], start=1):
                if type(entry) is not dict or set(entry) != {"preset", "changes"}:
                    raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_CONTEXT_INVALID")
                versioned = entry["preset"]
                if (
                    type(versioned) is not dict
                    or set(versioned) != {*unsigned_fields, "preset_digest"}
                    or type(entry["changes"]) is not dict
                ):
                    raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_CONTEXT_INVALID")
                versioned_unsigned = {
                    field: versioned[field] for field in unsigned_fields
                }
                if (
                    versioned.get("schema") != EXECUTABLE_PRESET_SCHEMA
                    or versioned.get("preset_id") != preset_id
                    or versioned.get("preset_version") != expected_version
                    or versioned.get("account_id") != base.get("account_id")
                    or versioned.get("strategy_version") != base.get("strategy_version")
                    or versioned.get("preset_digest") != executable_preset_digest(versioned_unsigned)
                ):
                    raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_CONTEXT_INVALID")
                expected_parent = None if prior_record is None else {
                    "preset_id": prior_record["preset_id"],
                    "preset_version": prior_record["preset_version"],
                    "preset_digest": prior_record["preset_digest"],
                }
                if versioned.get("parent") != expected_parent:
                    raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_PARENT_INVALID")
                wrapper_item = versioned.get("account_configuration")
                if (
                    type(wrapper_item) is not dict
                    or set(wrapper_item) != {"schema", "digest", "body"}
                    or type(wrapper_item.get("body")) is not dict
                ):
                    raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_CONTEXT_INVALID")
                versioned_body = _parse_body((
                    _canonical(wrapper_item["body"]) + "\n"
                ).encode("utf-8"))
                if (
                    wrapper_item.get("schema") != versioned_body.get("schema")
                    or wrapper_item.get("digest") != versioned_body.get("digest")
                    or versioned_body.get("account_id") != base.get("account_id")
                    or versioned_body.get("strategy_version") != base.get("strategy_version")
                ):
                    raise PaperRuntimeQualificationError("PAPER_PRESET_DERIVATION_CONTEXT_INVALID")
                derived = derive_executable_preset_configuration(
                    prior_body, entry["changes"],
                    command_key=versioned_body.get("command_key"),
                )
                if derived != versioned_body:
                    raise PaperRuntimeQualificationError(
                        "PAPER_PRESET_CONFIGURATION_FIELD_OUT_OF_SCOPE",
                    )
                policy_binding_chain.append(
                    validate_executable_preset_policy_binding(prior_body, versioned_body)
                )
                prior_body = versioned_body
                prior_record = versioned
                derived_target_record = versioned
            final_unsigned = {
                field: preset_record[field] for field in unsigned_fields
            }
            if (
                derived_target_record is None
                or derived_target_record["preset_digest"] != preset_digest
                or {**final_unsigned, "preset_digest": preset_digest}
                    != {field: derived_target_record[field] for field in (*unsigned_fields, "preset_digest")}
                or prior_body != target
            ):
                raise PaperRuntimeQualificationError("PAPER_PRESET_CONFIGURATION_DERIVATION_MISMATCH")
        except PaperRuntimeQualificationError as exc:
            derivation_reason = exc.code
        except PaperAccountConfigError as exc:
            derivation_reason = exc.code
        except Exception:
            derivation_reason = "PAPER_PRESET_DERIVATION_CONTEXT_INVALID"
        if derivation_reason is None:
            dependencies.append(_verified("preset.derivation", {
                "base_configuration_digest": derivation_base["digest"],
                "preset_id": preset_id,
                "preset_version": preset_version,
                "preset_digest": preset_digest,
                "lineage_versions": len(derivation_context["lineage"]),
            }))
        else:
            dependencies.append(_missing(
                "preset.derivation", derivation_reason, invalid=True,
            ))

        policy_binding_facts = None
        policy_binding_reason = None
        try:
            if derivation_reason is not None:
                raise PaperAccountConfigError("PAPER_PRESET_CONFIGURATION_DERIVATION_INVALID")
            # The bundle is selected strictly by the original owner's current
            # base schema: CONFIG/7 admits only its daily /10 bundle and
            # CONFIG/6 only its minute bundle.  A missing or mixed day/minute
            # pair is never a valid preset policy rebind.
            if base.get("schema") not in {SCHEMA_V6, SCHEMA_V7}:
                raise PaperRuntimeQualificationError("PAPER_PRESET_OWNER_BINDING_INVALID")
            daily = base.get("schema") == SCHEMA_V7
            bundle_field = "daily_execution_bundle" if daily else "execution_bundle"
            forbidden_field = "execution_bundle" if daily else "daily_execution_bundle"
            if (
                forbidden_field in base or forbidden_field in target
                or type(base.get(bundle_field)) is not dict
                or type(target.get(bundle_field)) is not dict
            ):
                raise PaperRuntimeQualificationError("PAPER_PRESET_POLICY_BINDING_INVALID")
            base_bundle = base[bundle_field]
            target_bundle = target[bundle_field]
            base_manifest = base_bundle["policy_manifest"]
            target_manifest = target_bundle["policy_manifest"]
            if type(execution_policy) is not PaperDefaultPolicy:
                raise PaperRuntimeQualificationError("PAPER_PRESET_RUNTIME_POLICY_BINDING_STALE")
            runtime_manifest = json.loads(_canonical(execution_policy.manifest()))
            if (
                runtime_manifest != base_manifest
                or policy_binding_digest(runtime_manifest) != base.get("policy_digest")
            ):
                raise PaperRuntimeQualificationError("PAPER_PRESET_RUNTIME_POLICY_BINDING_STALE")
            target_policy = paper_default_policy_from_manifest(target_manifest)
            rebuilt_target_manifest = json.loads(_canonical(target_policy.manifest()))
            if (
                not policy_binding_chain
                or policy_binding_chain[-1]["target_policy_id"] != target.get("policy_id")
                or policy_binding_chain[-1]["target_policy_digest"] != target.get("policy_digest")
                or type(target_policy) is not PaperDefaultPolicy
                or rebuilt_target_manifest != target_manifest
                or target_policy.policy_id != target.get("policy_id")
                or policy_binding_digest(rebuilt_target_manifest) != target.get("policy_digest")
            ):
                raise PaperRuntimeQualificationError("PAPER_PRESET_POLICY_BINDING_INVALID")
            policy_binding_facts = {
                "base_policy_id": base.get("policy_id"),
                "base_policy_digest": base.get("policy_digest"),
                "target_policy_id": target.get("policy_id"),
                "target_policy_digest": target.get("policy_digest"),
                "derivation_steps": policy_binding_chain,
            }
        except PaperRuntimeQualificationError as exc:
            policy_binding_reason = exc.code
        except PaperAccountConfigError as exc:
            policy_binding_reason = exc.code
        except Exception:
            policy_binding_reason = "PAPER_PRESET_POLICY_BINDING_INVALID"
        if policy_binding_reason is None:
            dependencies.append(_verified("preset.policy_binding", policy_binding_facts))
        else:
            dependencies.append(_missing(
                "preset.policy_binding", policy_binding_reason, invalid=True,
            ))

        variable_fields = {
            "max_position_lots", "max_cash_fraction", "exclude_symbols",
            "research_universe_max", "research_interval_minutes",
            "market_observation_interval_seconds", "command_key", "digest",
            "policy_id", "policy_digest", "execution_bundle", "daily_execution_bundle",
            "phase_execution_binding", "minimum_listing_calendar_months",
            "schedule", "schedule_version",
        }
        immutable_fields = (set(base) | set(target)) - variable_fields
        if any(base.get(field) != target.get(field) for field in immutable_fields):
            dependencies.append(_missing(
                "preset.configuration", "PAPER_PRESET_CONFIGURATION_FIELD_OUT_OF_SCOPE", invalid=True,
            ))
        for field in ("calendar_id", "calendar_digest"):
            if base.get(field) != target.get(field):
                dependencies.append(_missing(
                    "preset." + field, "PAPER_PRESET_ACCOUNT_BINDING_CHANGED", invalid=True,
                ))
        base_schedule = base.get("schedule")
        target_schedule = target.get("schedule")
        cadence_changed = any(
            base.get(field) != target.get(field)
            for field in ("research_interval_minutes", "market_observation_interval_seconds")
        )
        if type(base_schedule) is not dict or type(target_schedule) is not dict:
            dependencies.append(_missing(
                "preset.schedule", "PAPER_PRESET_SCHEDULE_INVALID", invalid=True,
            ))
        elif cadence_changed:
            stable_fields = set(base_schedule) - {"version", "run_times"}
            if (
                target_schedule.get("version") != base_schedule.get("version", 0) + 1
                or target.get("schedule_version") != target_schedule.get("version")
                or any(base_schedule.get(field) != target_schedule.get(field) for field in stable_fields)
            ):
                dependencies.append(_missing(
                    "preset.schedule", "PAPER_PRESET_SCHEDULE_VERSION_INVALID", invalid=True,
                ))
        elif (
            base_schedule != target_schedule
            or base.get("schedule_version") != target.get("schedule_version")
        ):
            dependencies.append(_missing(
                "preset.schedule", "PAPER_PRESET_SCHEDULE_OUT_OF_SCOPE", invalid=True,
            ))

        facts = {
            "runtime_binding_digest": current.binding_digest,
            "runtime_generation": current.generation,
            "account_id": current.account_id,
            "base_configuration_digest": current.configuration_digest,
            "preset_id": preset_id,
            "preset_version": preset_version,
            "preset_digest": preset_digest,
            "target_configuration_digest": target["digest"],
            "target_policy_id": target["policy_id"],
            "target_policy_digest": target["policy_digest"],
            "lease_owner_identity": id(profile_lease),
        }
        dependencies.append(_verified("preset.binding", facts))
        evidence_digest = digest({
            **facts, "dependencies": [row.as_dict() for row in dependencies],
        })
        state = "ADMISSIBLE" if all(row.reason_code is None for row in dependencies) else "NOT_READY"
        return PaperPresetQualificationReport(
            state=state,
            account_id=base["account_id"],
            preset_id=preset_id,
            preset_version=preset_version,
            preset_digest=preset_digest,
            configuration_digest=target["digest"],
            policy_digest=target["policy_digest"],
            runtime_binding_digest=current.binding_digest,
            runtime_generation=current.generation,
            evidence_digest=evidence_digest,
            dependencies=tuple(dependencies),
        )

    def _only_published_clock_is_transient(self, rows) -> bool:
        """Keep a published service fact only across a precisely identified clock hold.

        This is a narrow continuity rule, not readiness: every other current
        owner must still verify, and both the inference owner and clock owner
        must identify the same transient condition. Stale, rollback, source,
        route, lease, configuration, and all other failures revoke normally.
        """
        from aq_next._paper_model_qualification import _InferenceQualificationReceipt

        capability = self._published
        lease = capability._lease_ref() if type(capability) is PaperRuntimeQualifiedCapability else None
        if (
            type(capability) is not PaperRuntimeQualifiedCapability
            or capability._owner_ref() is not self
            or capability._generation != self._generation
            or capability._binding_digest != self._binding_digest(json.loads(self._configuration_json))
            or lease is None
        ):
            return False
        lifecycle = self._inference_qualification
        with lifecycle._lock:
            receipt = lifecycle._receipt
            active_permit = lifecycle._active_permit
            application = lifecycle._application_ref() if lifecycle._application_ref is not None else None
        configuration = json.loads(self._configuration_json)
        try:
            from aq_next._paper_model_qualification import _trusted_profile_id

            trusted_profile_id = _trusted_profile_id(
                application, lease,
                expected_configuration_digest=configuration.get("digest"),
            )
        except Exception:
            trusted_profile_id = None
        if (
            type(receipt) is not _InferenceQualificationReceipt
            or receipt.publication_generation != self._generation
            or receipt.clock_owner is not self._resource_bindings.get("ledger_clock")
            or receipt.lease_nonce is not capability._lease_nonce
            or receipt.lease_nonce is not getattr(lease, "_close_lease_nonce", None)
            or active_permit is not None
            or application is None
            or receipt.profile_id != trusted_profile_id
        ):
            return False
        if (
            receipt.configuration_digest != configuration.get("digest")
            or receipt.policy_digest != configuration.get("policy_digest")
            or receipt.account_id != configuration.get("account_id")
        ):
            return False

        by_key: dict[str, list[RuntimeQualificationDependency]] = {}
        for row in rows:
            by_key.setdefault(row.key, []).append(row)
        clock_rows = by_key.get("trusted_clock", ())
        inference_rows = by_key.get("model.inference", ())
        if len(clock_rows) != 1 or len(inference_rows) != 1:
            return False
        clock_reason = clock_rows[0].reason_code
        inference_reason = inference_rows[0].reason_code
        matching_inference_reason = {
            "PAPER_TRUSTED_CLOCK_REALIGNING": "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REALIGNING",
            "PAPER_TRUSTED_CLOCK_REFRESHING": "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REFRESHING",
        }.get(clock_reason)
        if (
            clock_rows[0].state != "NOT_READY"
            or matching_inference_reason is None
        ):
            return False

        # PIT/NEWS summary rows are derived from the inference receipt. If
        # the receipt read already saw the same clock become fresh, it can be
        # VERIFIED while this earlier status sample remains NOT_READY; that
        # is safe to preserve because the full receipt revalidation passed.
        requires_news = configuration["strategy_version"] != MARKET_PAPER_STRATEGY
        derived_keys = ("market.pit", "news.coverage") if requires_news else ("market.pit",)
        derived_rows = {}
        for key in derived_keys:
            matches = by_key.get(key, ())
            if len(matches) != 1:
                return False
            derived_rows[key] = matches[0]

        if inference_rows[0].state == "VERIFIED":
            if any(row.state != "VERIFIED" for row in derived_rows.values()):
                return False
        elif (
            inference_rows[0].state != "NOT_READY"
            or inference_reason != matching_inference_reason
            or derived_rows["market.pit"].state != "NOT_READY"
            or derived_rows["market.pit"].reason_code != "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED"
            or (requires_news and (
                derived_rows["news.coverage"].state != "NOT_READY"
                or derived_rows["news.coverage"].reason_code not in {
                    "PAPER_NEWS_SOURCE_NOT_READY",
                    "PAPER_CONFIG6_NEWS_COVERAGE_NOT_QUALIFIED",
                }
            ))
        ):
            return False

        allowed = {"trusted_clock"}
        if inference_rows[0].state != "VERIFIED":
            allowed.update(("model.inference", *derived_keys))
        return all(_dependency_satisfied(row) or row.key in allowed for row in rows)

    def publish(self, *, resources, profile_lease, execution_policy) -> PaperRuntimeQualifiedCapability:
        report = self.inspect(resources=resources, profile_lease=profile_lease, execution_policy=execution_policy)
        if report.reason_codes:
            raise PaperRuntimeQualificationError(report.reason_codes[0], report=report)
        try:
            with profile_lease.operation():
                # Recheck immediately inside the original Lease fence. The
                # preceding report alone is never publication authority.
                report = self.inspect(resources=resources, profile_lease=profile_lease, execution_policy=execution_policy)
                if report.reason_codes:
                    raise PaperRuntimeQualificationError(report.reason_codes[0], report=report)
                with self._lock:
                    if report.generation != self._generation:
                        raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_GENERATION_CHANGED", report=report)
                    published_generation = self._generation + 1
                    if not self._inference_qualification.adopt_runtime_publication_generation(
                        prior_generation=self._generation,
                        published_generation=published_generation,
                        dependencies=report.dependencies,
                        resources=resources,
                        profile_lease=profile_lease,
                        execution_policy=execution_policy,
                    ):
                        raise PaperRuntimeQualificationError(
                            "PAPER_RUNTIME_QUALIFICATION_INFERENCE_RECEIPT_INVALID", report=report,
                        )
                    self._generation = published_generation
                    capability = PaperRuntimeQualifiedCapability(
                        owner=self, lease=profile_lease, generation=self._generation,
                        binding_digest=report.binding_digest,
                        evidence_digest=digest([row.as_dict() for row in report.dependencies]),
                        _token=_CAPABILITY_TOKEN,
                    )
                    self._published = capability
                    self._revoked = False
                    return capability
        except ProfileLeaseError as exc:
            self.revoke()
            raise PaperRuntimeQualificationError(exc.code, report=report) from None

    def revalidate(self, capability, *, resources, profile_lease, execution_policy):
        self.assert_resources(resources)
        if type(profile_lease) is not ProfileLease:
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LEASE_INVALID")
        try:
            with profile_lease.operation():
                return self._revalidate_under_lease(
                    capability, resources=resources, profile_lease=profile_lease,
                    execution_policy=execution_policy,
                )
        except ProfileLeaseError as exc:
            self.revoke()
            report = self.inspect(resources=resources, profile_lease=profile_lease, execution_policy=execution_policy)
            raise PaperRuntimeQualificationError(exc.code, report=report) from None

    def _revalidate_under_lease(self, capability, *, resources, profile_lease, execution_policy):
        self.assert_resources(resources)
        with self._lock:
            if (
                type(capability) is not PaperRuntimeQualifiedCapability
                or capability is not self._published
                or capability._owner_ref() is not self
                or capability._generation != self._generation
                or capability._lease_ref() is not profile_lease
                or capability._lease_nonce is not getattr(profile_lease, "_close_lease_nonce", None)
            ):
                raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_CAPABILITY_NOT_ISSUED")
        report = self.inspect(resources=resources, profile_lease=profile_lease, execution_policy=execution_policy)
        if report.reason_codes:
            raise PaperRuntimeQualificationError(report.reason_codes[0], report=report)
        with self._lock:
            if (
                capability is not self._published or capability._generation != self._generation
                or capability._binding_digest != report.binding_digest
                or capability._evidence_digest != digest([row.as_dict() for row in report.dependencies])
            ):
                self._generation += 1
                self._source_use_generation += 1
                self._published = None
                self._revoked = True
                self._retire_historical_replay_owner()
                report = replace(
                    report, state="REVOKED", generation=self._generation,
                    dependencies=report.dependencies + (_missing("qualification", "PAPER_RUNTIME_QUALIFICATION_EVIDENCE_CHANGED"),),
                )
                raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_EVIDENCE_CHANGED", report=report)
        return capability


def _register_config6_runtime_owner(resources, profile: Path, configuration: Mapping[str, Any]):
    """Private normal-builder seam; public Resources construction grants nothing."""
    if configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6":
        raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_CONFIGURATION_INVALID")
    return _RuntimeQualificationOwner(resources, profile, configuration, _token=_OWNER_TOKEN)


def _register_config7_runtime_owner(resources, profile: Path, configuration: Mapping[str, Any]):
    """Daily mode uses the same owner and opaque publication lifecycle."""
    if configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7":
        raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_CONFIGURATION_INVALID")
    return _RuntimeQualificationOwner(resources, profile, configuration, _token=_OWNER_TOKEN)


__all__ = [
    "QUALIFICATION_SCHEMA", "PaperRuntimeQualificationError",
    "PaperRuntimeQualificationReport", "PaperRuntimeQualifiedCapability",
    "PaperPresetQualificationReport", "RuntimeQualificationDependency",
]
