"""Private five-role inference qualification over the original Paper owners.

This module owns no model, market, NEWS, or finance adapter.  It can only ask
the already-issued Config/6 resource owner to run a bounded probe after the
original source owners prove their static rights and capacity.  Missing source
owners remain explicit NOT_READY dependencies and stop before the resolver.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from threading import RLock, local
from typing import Any, Mapping
import weakref

from aq_next.contracts import digest


_PROBE_TOKEN = object()
_PERSONAL_TASK_TOKEN = object()
_PERSONAL_EXECUTION_TOKEN = object()
_PROBE_REPORT_SCHEMA = "AQN-PAPER-INFERENCE-QUALIFICATION-PROBE/1"
_MODEL_ROLE_IDS = (
    "market_analyst", "fundamental_analyst", "news_announcement_analyst",
    "counter_reviewer", "synthesizer",
)


def _configuration_digest(owner) -> str:
    return str(json.loads(owner._configuration_json)["digest"])


def _trusted_profile_id(application, profile_lease, *, expected_configuration_digest=None) -> str:
    """Read the original Session-bound Team identity for this exact Lease.

    Assembled CONFIG/6 profiles predate the optional paper-profile manifest.
    The normal Team path already derives ``profile_id`` from verified Session
    metadata via ``trusted_runtime_identity``; SAFE15 revalidates that same
    account configuration, assembly receipt, Session, and policy binding.
    Keep this qualification binding on that shared identity instead of
    inventing a manifest or accepting a caller-supplied identity.
    """
    from pathlib import Path
    from aq_next.paper_application import PaperApplication
    from aq_next.persistence.profile_lease import ProfileLease

    if (
        type(application) is not PaperApplication
        or type(profile_lease) is not ProfileLease
        or getattr(application, "_profile_lease", None) is not profile_lease
    ):
        raise ValueError("PAPER_INFERENCE_QUALIFICATION_PROFILE_INVALID")
    profile_root = Path(application._profile_dir).resolve(strict=True)
    if profile_lease.profile_root.resolve(strict=True) != profile_root:
        raise ValueError("PAPER_INFERENCE_QUALIFICATION_PROFILE_INVALID")
    profile_lease.assert_owner()
    identity_reader = getattr(application, "_safe15_identity", None)
    if not callable(identity_reader):
        raise ValueError("PAPER_INFERENCE_QUALIFICATION_PROFILE_INVALID")
    identity = identity_reader()
    if type(identity) is not dict:
        raise ValueError("PAPER_INFERENCE_QUALIFICATION_PROFILE_INVALID")
    profile_id = identity.get("profile_id")
    account_digest = identity.get("account_configuration_digest")
    session_digest = identity.get("configuration_digest")
    if (
        type(profile_id) is not str
        or not profile_id.startswith("paper-profile:")
        or len(profile_id) != len("paper-profile:") + 64
        or any(
            char not in "0123456789abcdef"
            for char in profile_id[len("paper-profile:"):]
        )
        or type(account_digest) is not str
        or type(session_digest) is not str
        or len(account_digest) != 64
        or len(session_digest) != 64
        or any(char not in "0123456789abcdef" for char in account_digest + session_digest)
        or account_digest != session_digest
        or (expected_configuration_digest is not None
            and account_digest != expected_configuration_digest)
    ):
        raise ValueError("PAPER_INFERENCE_QUALIFICATION_PROFILE_INVALID")
    return profile_id


@dataclass(frozen=True)
class InferenceQualificationProbeReport:
    state: str
    task_id: str
    run_id: str | None
    reason_codes: tuple[str, ...]
    attempted_role_ids: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": _PROBE_REPORT_SCHEMA,
            "state": self.state,
            "task_id": self.task_id,
            "run_id": self.run_id,
            "reason_codes": list(self.reason_codes),
            "attempted_role_ids": list(self.attempted_role_ids),
            "broker_capability": False,
            "live_capability": False,
        }


class _QualificationProbePermit:
    """One-run, owner-only authority to enter the frozen Team runner."""

    __slots__ = (
        "_owner_ref", "_resources_ref", "_application_ref", "_lease_ref",
        "_lease_nonce", "_owner_generation", "_permit_epoch", "_task_id", "_run_id",
        "_configuration_digest", "_policy_digest", "_profile_id", "_account_id",
        "_snapshot_hash", "_evidence_digest", "_route_digests", "_snapshot",
        "_expires_at", "_control_gate_ref", "_control_epoch", "_clock_ref",
        "_clock_generation", "_clock_binding_id", "_clock_provider_id",
        "_clock_issued_lower", "_clock_issued_upper", "_used",
    )

    def __init__(
        self, *, owner, resources, application, profile_lease, owner_generation: int,
        permit_epoch: int,
        task_id: str, run_id: str, configuration_digest: str,
        policy_digest: str, profile_id: str, account_id: str, snapshot_hash: str,
        evidence_digest: str, route_digests: tuple[str, ...], snapshot: object,
        expires_at: str, control_gate, control_epoch: int, clock_owner,
        clock_generation: int, clock_binding_id: str, clock_provider_id: str,
        clock_reading, _token: object,
    ) -> None:
        if _token is not _PROBE_TOKEN:
            raise TypeError("PAPER_INFERENCE_QUALIFICATION_PERMIT_PRIVATE")
        object.__setattr__(self, "_owner_ref", weakref.ref(owner))
        object.__setattr__(self, "_resources_ref", weakref.ref(resources))
        object.__setattr__(self, "_application_ref", weakref.ref(application))
        object.__setattr__(self, "_lease_ref", weakref.ref(profile_lease))
        object.__setattr__(self, "_lease_nonce", profile_lease._close_lease_nonce)
        object.__setattr__(self, "_owner_generation", owner_generation)
        object.__setattr__(self, "_permit_epoch", permit_epoch)
        object.__setattr__(self, "_task_id", task_id)
        object.__setattr__(self, "_run_id", run_id)
        object.__setattr__(self, "_configuration_digest", configuration_digest)
        object.__setattr__(self, "_policy_digest", policy_digest)
        object.__setattr__(self, "_profile_id", profile_id)
        object.__setattr__(self, "_account_id", account_id)
        object.__setattr__(self, "_snapshot_hash", snapshot_hash)
        object.__setattr__(self, "_evidence_digest", evidence_digest)
        object.__setattr__(self, "_route_digests", tuple(route_digests))
        object.__setattr__(self, "_snapshot", snapshot)
        object.__setattr__(self, "_expires_at", expires_at)
        object.__setattr__(self, "_control_gate_ref", weakref.ref(control_gate))
        object.__setattr__(self, "_control_epoch", control_epoch)
        object.__setattr__(self, "_clock_ref", weakref.ref(clock_owner))
        object.__setattr__(self, "_clock_generation", clock_generation)
        object.__setattr__(self, "_clock_binding_id", clock_binding_id)
        object.__setattr__(self, "_clock_provider_id", clock_provider_id)
        object.__setattr__(self, "_clock_issued_lower", clock_reading.lower)
        object.__setattr__(self, "_clock_issued_upper", clock_reading.upper)
        object.__setattr__(self, "_used", False)

    def __setattr__(self, _name, _value):
        raise TypeError("PAPER_INFERENCE_QUALIFICATION_PERMIT_IMMUTABLE")

    def __copy__(self):
        raise TypeError("PAPER_INFERENCE_QUALIFICATION_PERMIT_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("PAPER_INFERENCE_QUALIFICATION_PERMIT_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("PAPER_INFERENCE_QUALIFICATION_PERMIT_UNSERIALIZABLE")


def _personal_failure(code):
    from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

    raise PaperRuntimeQualificationError(code)


class _PersonalResearchTaskPermit:
    """One original task's LOCAL input use, never an execution qualification."""

    __slots__ = (
        "_lifecycle", "_scope", "_task", "_evidence_json", "_refs", "_resolution",
        "_selections", "_automatic_permit", "_ledger_version", "_context", "_binding_json",
    )

    def __init__(self, *, lifecycle, scope, task, evidence, evidence_refs, resolution,
                 selections, automatic_permit, ledger_version, _token):
        if _token is not _PERSONAL_TASK_TOKEN:
            raise TypeError("PERSONAL_RESEARCH_TASK_PERMIT_PRIVATE")
        values = {
            "_lifecycle": lifecycle, "_scope": scope, "_task": task,
            "_evidence_json": json.dumps(evidence, sort_keys=True, separators=(",", ":"), allow_nan=False),
            "_refs": evidence_refs, "_resolution": resolution, "_selections": selections,
            "_automatic_permit": automatic_permit, "_ledger_version": ledger_version,
            "_context": None, "_binding_json": None,
        }
        for name, value in values.items():
            object.__setattr__(self, name, value)

    def __setattr__(self, _name, _value):
        raise TypeError("PERSONAL_RESEARCH_TASK_PERMIT_IMMUTABLE")

    def __copy__(self):
        raise TypeError("PERSONAL_RESEARCH_TASK_PERMIT_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("PERSONAL_RESEARCH_TASK_PERMIT_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("PERSONAL_RESEARCH_TASK_PERMIT_UNSERIALIZABLE")

    def assert_task(self, task, evidence, evidence_refs):
        if (task != self._task or type(evidence_refs) is not tuple or evidence_refs != self._refs
                or evidence != json.loads(self._evidence_json)):
            _personal_failure("PERSONAL_RESEARCH_TASK_BINDING_INVALID")
        self.assert_current()

    def assert_current(self):
        self._lifecycle._assert_personal_task_current(self)

    def bind_prepared_context(self, context, binding):
        from aq_next.data.equity_disclosures import QualifiedNewsDispatchCapability, REQUIRED_LOCAL_USES
        from aq_next.research.team_factory import PaperTeamRunContext
        from aq_next.research.team_router import TrustedTeamRoleRouter

        self.assert_current()
        resources = self._scope._resources_ref()
        router = getattr(getattr(context, "runner", None), "_role_router", None)
        news = getattr(getattr(context, "runner", None), "news_dispatch_capability", None)
        if (type(context) is not PaperTeamRunContext or self._context is not None
                or type(router) is not TrustedTeamRoleRouter
                or type(news) is not QualifiedNewsDispatchCapability
                or news is not router.news_dispatch_capability
                or news.registry is not resources.research_team_runner_factory.disclosure_registry
                or tuple(news.required_uses) != tuple(sorted(REQUIRED_LOCAL_USES))
                or news.instrument_ids != self._task.instrument_ids
                or router._binding != binding or context.binding != binding):
            _personal_failure("PERSONAL_RESEARCH_PREPARED_BINDING_INVALID")
        news.validate_evidence(json.loads(self._evidence_json), binding_hash=binding["binding_hash"])
        self._lifecycle._bind_prepared_context(
            self._scope, context=context, task=self._task, binding=binding,
            snapshot=self._scope._snapshot, evidence=json.loads(self._evidence_json),
            personal_task=self,
        )
        object.__setattr__(self, "_context", context)
        object.__setattr__(self, "_binding_json", json.dumps(binding, sort_keys=True, separators=(",", ":"), allow_nan=False))
        self.assert_current()

    @contextmanager
    def dispatch_guard(self, context):
        """Fence original preflight, token count and every real model attempt."""
        from aq_next.research.team_router import TeamRoleRouterError

        if context is not self._context or self._binding_json is None:
            _personal_failure("PERSONAL_RESEARCH_PREPARED_BINDING_INVALID")
        self.assert_current()
        router = context.runner._role_router
        original_news = router._check_news_dispatch
        original_policy = router._check_personal_policy
        original_complete = router.complete_role
        bounded_pair_name = "_check_bounded_model_policy_then_news"
        router_fields = vars(router)
        had_bounded_pair = bounded_pair_name in router_fields
        original_bounded_pair = router_fields.get(bounded_pair_name)
        binding = json.loads(self._binding_json)

        def check_news():
            try:
                self.assert_current()
                original_news()
            except Exception as exc:
                raise TeamRoleRouterError("PERSONAL_RESEARCH_TASK_REVOKED") from exc

        def check_policy(route, client, role_id, request_id, phase):
            try:
                self.assert_current()
                role = next((row for row in binding["roles"] if row["role_id"] == role_id), None)
                if (role is None or route not in (role["primary"], *role["fallbacks"])
                        or type(request_id) is not str or not request_id
                        or phase not in {"PREFLIGHT", "TOKEN_COUNT", "MODEL_DISPATCH"}
                        or router._binding != binding):
                    return "PERSONAL_RESEARCH_POLICY_REVOKED"
                return original_policy(route, client, role_id, request_id, phase)
            except Exception:
                return "PERSONAL_RESEARCH_POLICY_REVOKED"

        def check_bounded_policy_then_news(route, client, role_id, request_id):
            capacity = route.get("capacity") if isinstance(route, Mapping) else None
            if (not isinstance(capacity, Mapping) or capacity.get("admission_mode") != "BOUNDED"
                    or router._check_bounded_model_policy_then_news is not check_bounded_policy_then_news
                    or router._check_personal_policy is not check_policy
                    or router._check_news_dispatch is not check_news):
                return "PERSONAL_RESEARCH_TASK_REVOKED"
            # check_policy already proves this exact task, including NEWS and
            # market inputs. Still invoke the independently installed NEWS
            # hook (which may also fence valuation or recovery). The router's
            # final full check after capacity/credential work is unchanged.
            code = check_policy(route, client, role_id, request_id, "MODEL_DISPATCH")
            if code is not None:
                return code
            try:
                original_news()
            except Exception:
                return "PERSONAL_RESEARCH_TASK_REVOKED"
            return None

        def complete_role(*args, **kwargs):
            self.assert_current()
            try:
                return original_complete(*args, **kwargs)
            finally:
                self.assert_current()

        router._check_news_dispatch = check_news
        router._check_personal_policy = check_policy
        router._check_bounded_model_policy_then_news = check_bounded_policy_then_news
        router.complete_role = complete_role
        try:
            yield
            self.assert_current()
        finally:
            router._check_news_dispatch = original_news
            router._check_personal_policy = original_policy
            if had_bounded_pair:
                router_fields[bounded_pair_name] = original_bounded_pair
            else:
                router_fields.pop(bounded_pair_name, None)
            router.complete_role = original_complete


def require_personal_research_task_permit(
    value, *, task, evidence, evidence_refs, runtime=None, factory=None,
):
    """Factory/Runtime/Team consume only the original task-bound owner object."""
    if type(value) is not _PersonalResearchTaskPermit:
        _personal_failure("PERSONAL_RESEARCH_TASK_PERMIT_REQUIRED")
    application = value._scope._application_ref()
    resources = value._scope._resources_ref()
    if (application is None or resources is None
            or runtime is not None and runtime is not application._runtime
            or factory is not None and factory is not resources.research_team_runner_factory):
        _personal_failure("PERSONAL_RESEARCH_TASK_OWNER_MISMATCH")
    value.assert_task(task, evidence, evidence_refs)
    return value


@dataclass(frozen=True)
class _PersonalCompletedResultProof:
    """Original immutable result references, not a replay or an authorization."""

    result: object
    result_fingerprint: str
    snapshot_binding: dict
    snapshot_binding_fingerprint: str
    initial_book_json: str
    session_id: str
    session_profile_binding: str
    session_head: tuple


class _PersonalTaskExecutionCapability:
    """Only the original owner's current completed-task context can use this."""

    __slots__ = (
        "task_id", "run_id", "snapshot_id", "snapshot_hash", "account_id",
        "configuration_digest", "policy_id", "policy_digest", "source_revision",
        "execution_consumers", "dependencies", "owner_generation", "expires_at",
        "_lifecycle", "_permit", "_epoch", "_scheduled_task", "_proof", "_policy",
        "_source_view", "_source_binding_json", "_rights", "_scheduler_head",
        "_route_clients", "_usage_store",
    )

    def __init__(self, *, _token, **values):
        if _token is not _PERSONAL_EXECUTION_TOKEN or set(values) != set(self.__slots__):
            raise TypeError("PERSONAL_TASK_EXECUTION_CAPABILITY_PRIVATE")
        for name, value in values.items():
            object.__setattr__(self, name, value)

    def __setattr__(self, _name, _value):
        raise TypeError("PERSONAL_TASK_EXECUTION_CAPABILITY_IMMUTABLE")

    def __copy__(self):
        raise TypeError("PERSONAL_TASK_EXECUTION_CAPABILITY_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("PERSONAL_TASK_EXECUTION_CAPABILITY_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("PERSONAL_TASK_EXECUTION_CAPABILITY_UNSERIALIZABLE")

    @property
    def application(self):
        return self._permit._scope._application_ref()

    @property
    def root_spec(self):
        return self.application._spec

    @property
    def task(self):
        return self._scheduled_task


@dataclass(frozen=True)
class _InferenceQualificationReceipt:
    task_id: str
    run_id: str
    binding_hash: str
    configuration_digest: str
    policy_digest: str
    profile_id: str
    account_id: str
    lease_nonce: object
    permit_generation: int
    publication_generation: int | None
    control_gate: object
    control_epoch: int
    clock_owner: object
    clock_generation: int
    clock_binding_id: str
    clock_provider_id: str
    clock_issued_lower: datetime
    clock_issued_upper: datetime
    probe_expires_at: str
    attempted_role_ids: tuple[str, ...]
    route_digests: tuple[str, ...]
    route_clients: tuple[tuple[str, object], ...]
    usage_store: object
    pit_source_rights: object
    news_source_rights: object
    task: object
    binding: dict[str, Any]
    evidence: dict[str, Any]
    news_capability: object
    snapshot: object
    daily_source_rights: object | None = None
    daily_scope_binding_json: str | None = None
    daily_scope_task_key: str | None = None
    qualified_scope_digest: str | None = None


class _InferenceQualificationLifecycle:
    """App-bound owner lifecycle.  No caller can submit evidence or callbacks."""

    def __init__(self, owner, resources, profile):
        self._owner_ref = weakref.ref(owner)
        self._resources_ref = weakref.ref(resources)
        self._profile = profile
        self._lock = RLock()
        self._application_ref = None
        self._permit_epoch = 0
        self._active_permit: _QualificationProbePermit | None = None
        self._active_binding_hash: str | None = None
        self._receipt: _InferenceQualificationReceipt | None = None
        self._daily_scope_receipts: dict[tuple[str, str, int], _InferenceQualificationReceipt] = {}
        self._source_rights: dict[str, object] = {}
        self._daily_scope_source_rights: dict[tuple[str, str, int], dict[str, object]] = {}
        self._personal_execution = local()

    def _daily_scope_key(self):
        from aq_next.daily_scope_source import current_daily_scope_source_view

        owner = self._owner_ref()
        market = getattr(owner, "_execution_market_owner", None)
        view = current_daily_scope_source_view(market)
        if view is not None and view.purpose != "RESEARCH_TASK":
            raise ValueError("PAPER_DAILY_RESEARCH_SCOPE_REQUIRED")
        if view is None or view.spec.schedule.daily_scope_binding_json is None:
            return None
        binding = view.spec.schedule.daily_scope_binding_json
        task_key = view.task.task_key
        generation = getattr(market, "_qualification_source_rights_generation", None)
        if (type(binding) is not str or not binding or type(task_key) is not str
                or not task_key or type(generation) is not int or generation < 0):
            raise ValueError("PAPER_DAILY_SOURCE_SCOPE_NOT_QUALIFIED")
        return (binding, task_key, generation)

    def _receipt_for_current_scope(self):
        key = self._daily_scope_key()
        with self._lock:
            return self._receipt if key is None else self._daily_scope_receipts.get(key)

    def _save_receipt_for_current_scope(self, receipt):
        key = self._daily_scope_key()
        with self._lock:
            if key is None:
                self._receipt = receipt
            else:
                self._daily_scope_receipts[key] = receipt

    def _source_bucket(self):
        """Keep root and immutable task-scope rights in their original owner."""
        from aq_next.daily_scope_source import current_daily_scope_source_view

        owner = self._owner_ref()
        market = getattr(owner, "_execution_market_owner", None)
        view = current_daily_scope_source_view(market)
        if view is not None and view.purpose != "RESEARCH_TASK":
            raise ValueError("PAPER_DAILY_RESEARCH_SCOPE_REQUIRED")
        if view is None or view.spec.schedule.daily_scope_binding_json is None:
            return self._source_rights
        key = self._daily_scope_key()
        with self._lock:
            # A new source generation gets an empty family. No stale root or
            # earlier-family grant is copied, relabelled or revoked here.
            return self._daily_scope_source_rights.setdefault(key, {})

    def _model_probe_scope(self, resources, *, application, profile_lease, execution_policy):
        from aq_next.daily_scope_source import current_daily_scope_source_view
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        market = getattr(resources.snapshot_resolver, "__self__", None)
        view = current_daily_scope_source_view(market)
        kwargs = {}
        if view is not None and view.purpose != "RESEARCH_TASK":
            raise ValueError("PAPER_DAILY_RESEARCH_SCOPE_REQUIRED")
        if view is not None and view.spec.schedule.daily_scope_binding_json is not None:
            if (view.resources is not resources or view.application is not application
                    or execution_policy is not application._spec.policy
                    and execution_policy is not view.spec.policy):
                raise ValueError("PAPER_DAILY_SOURCE_SCOPE_NOT_QUALIFIED")
            execution_policy = view.spec.policy
            kwargs["daily_scope_task"] = view.task
        scope = PaperRuntimeResources.model_qualification_probe_scope(
            resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, **kwargs,
        )
        return scope, execution_policy

    def bind_application(self, application) -> None:
        from aq_next.paper_application import PaperApplication

        if type(application) is not PaperApplication:
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_APPLICATION_INVALID")
        resources = self._resources_ref()
        if resources is None or getattr(application, "_runtime_qualification_resources", None) is not resources:
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_RESOURCES_MISMATCH")
        with self._lock:
            current = self._application_ref() if self._application_ref is not None else None
            if current is not None and current is not application:
                raise ValueError("PAPER_INFERENCE_QUALIFICATION_APPLICATION_REBIND_REJECTED")
            self._application_ref = weakref.ref(application)

    def invalidate_active(self, *, clear_receipt: bool = False) -> None:
        with self._lock:
            self._permit_epoch += 1
            self._active_permit = None
            self._active_binding_hash = None
            if clear_receipt:
                self._receipt = None
                self._daily_scope_receipts.clear()
                self._source_rights.clear()
                self._daily_scope_source_rights.clear()

    def adopt_runtime_publication_generation(
        self, *, prior_generation: int, published_generation: int, dependencies,
        resources, profile_lease, execution_policy,
    ) -> bool:
        """Adopt only an unchanged, fully revalidated receipt for publication."""
        from dataclasses import replace
        from aq_next.paper_runtime_qualification import _dependency_satisfied, _verified

        if (
            type(prior_generation) is not int
            or type(published_generation) is not int
            or published_generation != prior_generation + 1
            or not dependencies
            or any(not _dependency_satisfied(row) for row in dependencies)
        ):
            return False
        owner = self._owner_ref()
        if owner is None:
            return False
        # Keep the same owner -> lifecycle lock order used by publication and
        # receipt revalidation.  In particular, do not hold the lifecycle lock
        # while calling _receipt_current: it finishes by taking both locks in
        # this order, and revoke may run concurrently from an app control path.
        with owner._lock:
            with self._lock:
                receipt = self._receipt
                application = self._application_ref() if self._application_ref is not None else None
                active_permit = self._active_permit
            receipt_generation = (
                None if receipt is None else
                receipt.permit_generation if receipt.publication_generation is None else
                receipt.publication_generation
            )
            if (
                receipt is None or application is None
                or receipt.daily_scope_binding_json is not None
                or receipt.daily_scope_task_key is not None
                or receipt.qualified_scope_digest is not None
                or owner._generation != prior_generation
                or receipt_generation != prior_generation
                or active_permit is not None
                or not self._receipt_current(
                    receipt, resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    require_original_control_epoch=True,
                )
            ):
                return False
            configuration = json.loads(owner._configuration_json)
            expected_inference = _verified("model.inference", {
                "task_id": receipt.task_id, "run_id": receipt.run_id,
                "binding_hash": receipt.binding_hash,
                "configuration_digest": receipt.configuration_digest,
                "policy_digest": receipt.policy_digest,
                "role_ids": list(receipt.attempted_role_ids),
                "route_digests": list(receipt.route_digests),
            })
            inference_rows = [row for row in dependencies if getattr(row, "key", None) == "model.inference"]
            if (
                len(inference_rows) != 1
                or inference_rows[0].as_dict() != expected_inference.as_dict()
                or configuration.get("digest") != receipt.configuration_digest
                or owner._resource_bindings.get("ledger_clock") is not receipt.clock_owner
            ):
                return False

            # Re-read the exact complete owner report while still inside the
            # owner publication fence. Stable owner/source identities match;
            # moving clock bounds are validated separately against the issued
            # bounded reading and calibration generation.
            try:
                current = owner._collect(
                    resources=resources, lease=profile_lease,
                    execution_policy=execution_policy,
                )
            except Exception:
                return False
            if (
                len(current) != len(dependencies)
                or [row.as_dict() for row in current] != [row.as_dict() for row in dependencies]
            ):
                return False
            with self._lock:
                if self._receipt is not receipt or self._active_permit is not None:
                    return False
                self._receipt = replace(receipt, publication_generation=published_generation)
            return True

    @staticmethod
    def _task_id(profile, configuration_digest: str, command_key: str) -> str:
        material = json.dumps(
            [str(profile), configuration_digest, command_key],
            ensure_ascii=True, separators=(",", ":"),
        ).encode("utf-8")
        return "qprobe-" + hashlib.sha256(material).hexdigest()[:40]

    @staticmethod
    def _as_instant(value: object) -> datetime:
        if type(value) is not str:
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_TIME_INVALID")
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_TIME_INVALID")
        return parsed.astimezone(timezone.utc)

    def _existing_attempt(
        self, store, task_id: str,
    ) -> tuple[bool, str | None, tuple[str, ...], bool]:
        """Read original TeamStore receipts before snapshot resolution or prepare."""
        from aq_next.research.team_records import TeamRecordStore

        if type(store) is not TeamRecordStore:
            return True, None, (), False
        try:
            bindings = tuple(row for row in store.list_bindings() if row.get("task_id") == task_id)
            runs = tuple(row for row in store.list_runs() if row.get("task_id") == task_id)
            roles = tuple(row for row in store.list_roles() if row.get("task_id") == task_id)
            if not bindings and not runs and not roles:
                return False, None, (), True
            run_ids = {row.get("run_id") for row in bindings + runs + roles if type(row.get("run_id")) is str}
            run_id = next(iter(run_ids)) if len(run_ids) == 1 else None
            role_ids = {
                row.get("role_id") for row in roles
                if type(row.get("role_id")) is str and row.get("role_id") in _MODEL_ROLE_IDS
            }
            # A malformed/incomplete run may have requests without a binding or
            # role summary. Read every same-task request journal directly so a
            # durable START/2 still makes this attempt UNKNOWN and non-replayable.
            for candidate_run_id in sorted(value for value in run_ids if type(value) is str):
                for item in store.list_requests(candidate_run_id):
                    request = item["request"]
                    if request.get("task_id") != task_id or not item.get("attempts"):
                        continue
                    role_id = request.get("role_id")
                    if role_id in _MODEL_ROLE_IDS:
                        role_ids.add(role_id)
            role_ids = tuple(sorted(role_ids))
            scan_complete = len(run_ids) == 1 and all(type(row.get("run_id")) is str for row in bindings + runs + roles)
            return True, run_id, role_ids, scan_complete
        except Exception:
            return True, None, (), False

    @staticmethod
    def _preflight_required(row) -> bool:
        key = row.key
        if key in {"model.inference", "market.pit", "news.coverage", "valuation"}:
            return False
        if key.startswith("model.route."):
            return True
        if key.startswith("execution.phase."):
            # This owner performs only a bounded five-role research probe. It
            # neither publishes the full runtime capability nor submits an
            # order, so phase-specific execution-source qualification belongs
            # to the later runtime publication gate, not this probe.
            return False
        return key in {
            "configuration", "profile_lease", "resources", "account.authority",
            "execution_policy", "trusted_clock", "model.usage_store", "research.scope",
            "market.pit.source_rights", "news.source_rights",
        }

    def _market_source_dependency(
        self, *, market_owner, common, purpose, store_key, row_key, account_id, probe_symbol,
        expected_contract_id, issue_rights, owner, daily_mode,
        requested_symbols=None,
    ):
        """Issue/revalidate one exact original static market-right capability."""
        from aq_next.paper_runtime_qualification import _missing, _verified
        from aq_next.data import paper_market_data
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        capability_type = getattr(
            paper_market_data, "PaperMarketQualificationSourceRights", None,
        )
        issuer = ObservedPaperMarketData.issue_qualification_source_rights
        revalidate = ObservedPaperMarketData.revalidate_qualification_source_rights
        revoke = ObservedPaperMarketData.revoke_qualification_source_rights
        with self._lock:
            capability = self._source_bucket().get(store_key)
        fallback_reason = (
            "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
            if daily_mode else "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
        )
        reason = fallback_reason
        if (
            type(capability_type) is not type
            or not callable(revalidate)
            or not callable(revoke)
        ):
            reason = (
                "PAPER_DAILY_SOURCE_RIGHTS_OWNER_NOT_IMPLEMENTED"
                if daily_mode else "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_OWNER_NOT_IMPLEMENTED"
            )
        else:
            request = {**common, "purpose": purpose}
            if capability is not None:
                try:
                    checked = revalidate(market_owner, capability, **request)
                    if type(checked) is not capability_type:
                        raise ValueError("market capability type")
                    capability = checked
                except Exception:
                    if issue_rights:
                        try:
                            revoke(market_owner, capability)
                        except Exception:
                            pass
                        with self._lock:
                            if self._source_bucket().get(store_key) is capability:
                                self._source_bucket().pop(store_key, None)
                        capability = None
                    else:
                        capability = None
            if capability is None and issue_rights and callable(issuer):
                capability = issuer(market_owner, **request)
            if capability is None:
                issuer_code = getattr(
                    market_owner, "last_qualification_source_rights_error", None,
                )
                if type(issuer_code) is str and (
                    issuer_code.startswith("PAPER_CONFIG6_PIT_")
                    or issuer_code.startswith("PAPER_DAILY_")
                ):
                    reason = (
                        "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
                        if daily_mode and issuer_code.startswith("PAPER_CONFIG6_PIT_")
                        else issuer_code
                    )
            if type(capability) is capability_type and callable(revalidate):
                checked = revalidate(market_owner, capability, **request)
                application = common["application"]
                if (
                    type(checked) is capability_type
                    and (
                        getattr(checked, "qualification", None) == "SOURCE"
                        or daily_mode and paper_market_data._personal_daily_qualification(
                            checked.qualification, expected_contract_id, checked.provider_id,
                        )
                    )
                    and getattr(checked, "configuration_digest", None)
                        == common["configuration_digest"]
                    and getattr(checked, "resource_binding_digest", None)
                        == common["resource_binding_digest"]
                    and getattr(checked, "qualified_scope_digest", None)
                        == common["qualified_scope_digest"]
                    and getattr(checked, "symbols", None) == common["symbols"]
                    and getattr(checked, "purpose", None) == purpose
                    and getattr(checked, "schema_id", None)
                        == paper_market_data.PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID
                    and getattr(checked, "account_id", None) == account_id
                    and getattr(checked, "provider_contract_id", None)
                        == expected_contract_id
                    and getattr(checked, "provider_id", None) is not None
                    and getattr(checked, "_owner", None) is market_owner
                    and getattr(checked, "_resources", None) is common["resources"]
                    and getattr(checked, "_application", None) is application
                    and getattr(checked, "_profile_lease", None)
                        is common["profile_lease"]
                    and getattr(checked, "_runtime", None)
                        is getattr(application, "_runtime", None)
                    and getattr(checked, "_policy", None)
                        is common["execution_policy"]
                    and type(getattr(checked, "revocation_generation", None)) is int
                    and checked.revocation_generation > 0
                    and type(getattr(checked, "evidence_digest", None)) is str
                    and re.fullmatch(r"[0-9a-f]{64}", checked.evidence_digest)
                        is not None
                    and all(
                        type(getattr(checked, name, None)) is int
                        and getattr(checked, name) > 0
                        for name in ("source_generation", "rights_generation")
                    )
                ):
                    with self._lock:
                        self._source_bucket()[store_key] = checked
                    evidence = {
                        "owner": "ObservedPaperMarketData",
                        "configuration_digest": common["configuration_digest"],
                        "resource_binding_digest": common["resource_binding_digest"],
                        "qualified_scope_digest": common["qualified_scope_digest"],
                        "symbols_digest": digest(list(common["symbols"])),
                        "probe_symbol": probe_symbol,
                        "source_generation": checked.source_generation,
                        "rights_generation": checked.rights_generation,
                        "revocation_generation": checked.revocation_generation,
                        "evidence_digest": checked.evidence_digest,
                        "qualification": checked.qualification,
                    }
                    if daily_mode:
                        evidence.update({
                            "provider_contract_id": checked.provider_contract_id,
                            "purpose": checked.purpose,
                        })
                    if checked.qualification == "PERSONAL_RESEARCH":
                        from aq_next.paper_runtime_qualification import _personal_research_dependency

                        return _personal_research_dependency(
                            row_key, evidence, requested_symbols=(
                                common["symbols"] if requested_symbols is None else requested_symbols
                            ), supported_symbols=checked.symbols,
                        )
                    return _verified(row_key, evidence)
                if reason == fallback_reason:
                    reason = fallback_reason
        return _missing(row_key, reason)

    def _static_source_dependencies(
        self, resources, runtime, *, application, profile_lease,
        execution_policy, issue_rights: bool, daily_market_only: bool = False,
    ) -> tuple[Any, ...]:
        """Revalidate same-owner static rights over the complete original universe."""
        from aq_next.paper_runtime_qualification import _missing, _verified
        from aq_next.paper_runtime_resources import PaperRuntimeResources
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

        daily_mode = (
            getattr(getattr(application, "_spec", None),
                    "account_configuration_schema", None)
            == "AQN-PAPER-ACCOUNT-CONFIG/7"
        )

        market_paper = (
            daily_mode
            and getattr(application._spec, "strategy_version", None) == MARKET_PAPER_STRATEGY
            and getattr(runtime, "_strategy_version", None) == MARKET_PAPER_STRATEGY
        )

        def _missing_sources(reason, *, invalid=False, news_reason="PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"):
            rows = [
                _missing("market.pit.source_rights", reason, invalid=invalid),
            ]
            if daily_mode:
                rows.append(_missing(
                    "market.daily_facts.source_rights", reason, invalid=invalid,
                ))
            if not market_paper:
                rows.append(_missing("news.source_rights", news_reason, invalid=invalid))
            return tuple(rows)

        resolver = resources.snapshot_resolver
        market_owner = getattr(resolver, "__self__", None)
        if (
            type(market_owner) is not ObservedPaperMarketData
            or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
            or ObservedPaperMarketData.is_bound_to_runtime(
                market_owner, runtime,
            ) is not True
        ):
            reason = (
                "PAPER_DAILY_SOURCE_RESOLVER_NOT_READY"
                if daily_mode else "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"
            )
            return _missing_sources(reason)

        owner = self._owner_ref()
        if owner is None:
            reason = "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"
            return _missing_sources(reason, invalid=True, news_reason=reason)
        configuration_digest = _configuration_digest(owner)
        try:
            owner_binding = owner.binding(resources)
            account_id = owner_binding["account_id"]
        except Exception:
            reason = "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"
            return _missing_sources(reason, invalid=True, news_reason=reason)
        try:
            scope, source_policy = self._model_probe_scope(
                resources,
                application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
            resource_binding_digest = scope.resource_binding_digest
            qualified_scope_digest = scope.qualified_scope_digest
            symbols = scope.symbols
        except Exception:
            reason = (
                "PAPER_DAILY_SOURCE_SCOPE_NOT_QUALIFIED"
                if daily_mode else "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED"
            )
            return _missing_sources(reason)
        common = {
            "resources": resources,
            "application": application,
            "profile_lease": profile_lease,
            "execution_policy": source_policy,
            "configuration_digest": configuration_digest,

            "resource_binding_digest": resource_binding_digest,
            "qualified_scope_digest": qualified_scope_digest,
            "symbols": symbols,

        }
        expected_contract_id = (
            "AQN-PAPER-DAILY-SOURCE-USE/1"
            if daily_mode else "AQN-PAPER-PIT-SOURCE-USE/1"
        )
        personal_policy = None
        market_common = common
        if daily_mode:
            from aq_next.data.personal_research_source import personal_source_policy, personal_supported_symbols

            try:
                personal_policy = personal_source_policy(market_owner)
                if personal_policy is not None:
                    market_common = {**common, "symbols": personal_supported_symbols(market_owner, symbols)}
            except Exception as exc:
                code = getattr(exc, "code", "PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
                return _missing_sources(code)
        try:
            pit = self._market_source_dependency(
                market_owner=market_owner, common=market_common,
                purpose="MODEL_QUALIFICATION", store_key="pit",
                row_key="market.pit.source_rights",
                expected_contract_id=expected_contract_id,
                issue_rights=issue_rights, owner=owner, daily_mode=daily_mode,
                account_id=account_id, probe_symbol=scope.probe_symbol,
                requested_symbols=symbols,
            )
        except Exception as exc:
            candidate = getattr(exc, "code", None)
            pit = _missing(
                "market.pit.source_rights",
                candidate if type(candidate) is str else (
                    "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY" if daily_mode
                    else "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
                ),
            )
        rows = [pit]
        if daily_mode:
            try:
                rows.append(self._market_source_dependency(
                    market_owner=market_owner, common=market_common,
                    purpose="DAILY_PAPER_FACTS", store_key="daily",
                    row_key="market.daily_facts.source_rights",
                    expected_contract_id=expected_contract_id,
                    issue_rights=issue_rights, owner=owner, daily_mode=daily_mode,
                    account_id=account_id, probe_symbol=scope.probe_symbol,
                    requested_symbols=symbols,
                ))
            except Exception as exc:
                candidate = getattr(exc, "code", None)
                rows.append(_missing(
                    "market.daily_facts.source_rights",
                    candidate if type(candidate) is str
                    else "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
                ))

            if daily_market_only:
                return tuple(rows)

            try:
                if personal_policy is not None and not issue_rights:
                    with self._lock:
                        listing_issued = self._source_bucket().get("daily_listing")
                    if listing_issued is None:
                        from aq_next.data.paper_daily_listing_source import daily_listing_source_binding

                        # With no issued capability, read the original owner to
                        # distinguish a cold cache from another purpose's last
                        # error. This is read-only and cannot issue listing use.
                        daily_listing_source_binding(market_owner, application._spec)
                rows.append(self._market_source_dependency(
                    market_owner=market_owner, common=common,
                    purpose="DAILY_LISTING_FACTS", store_key="daily_listing",
                    row_key="market.daily_listing.source_rights",
                    expected_contract_id="AQN-PAPER-DAILY-LISTING-SOURCE-USE/1",
                    issue_rights=issue_rights, owner=owner, daily_mode=True,
                    account_id=account_id, probe_symbol=scope.probe_symbol,
                ))
            except Exception as exc:
                candidate = getattr(exc, "code", None)
                rows.append(_missing(
                    "market.daily_listing.source_rights",
                    candidate if type(candidate) is str else "PAPER_DAILY_LISTING_SOURCE_NOT_READY",
                ))

            if market_paper:
                return tuple(rows)

            # F10 serves only the explicitly supported SH/SZ subset. The
            # actual selected rows still need guarded acquisition/first-seen
            # evidence and model-input authorization; BJ stays unsupported.
            financial_symbols = tuple(item for item in symbols if item.endswith((".SH", ".SZ")))
            try:
                if not financial_symbols:
                    from aq_next.data.paper_market_data import PaperMarketDataError

                    raise PaperMarketDataError("PAPER_DAILY_FINANCIAL_SCOPE_UNSUPPORTED")
                rows.append(self._market_source_dependency(
                    market_owner=market_owner, common={**common, "symbols": financial_symbols},
                    purpose="DAILY_FINANCIAL_INPUT", store_key="daily_financial",
                    row_key="market.daily_financial.source_rights",
                    expected_contract_id="AQN-PAPER-DAILY-FINANCIAL-SOURCE-USE/1",
                    issue_rights=issue_rights, owner=owner, daily_mode=True,
                    account_id=account_id, probe_symbol=financial_symbols[0],
                    requested_symbols=symbols if personal_policy is not None else None,
                ))
            except Exception as exc:
                candidate = getattr(exc, "code", None)
                rows.append(_missing(
                    "market.daily_financial.source_rights",
                    candidate if type(candidate) is str else "PAPER_DAILY_FINANCIAL_SOURCE_NOT_READY",
                ))

        news = None
        news_reason = "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
        registry = resources.equity_disclosure_registry
        try:
            from aq_next.data import equity_disclosures

            capability_type = getattr(
                equity_disclosures, "StaticQualifiedDisclosureRightsCapability", None,
            )
            issuer = EquityDisclosureProviderRegistry.issue_static_model_qualification_rights
            revalidate = EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights
            revoke = EquityDisclosureProviderRegistry.revoke_static_model_qualification_rights
            with self._lock:
                capability = self._source_bucket().get("news")
            if type(registry) is not EquityDisclosureProviderRegistry:
                news_reason = "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
            elif (
                type(capability_type) is not type
                or not callable(revalidate)
                or not callable(revoke)
            ):
                news_reason = "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_OWNER_NOT_IMPLEMENTED"
            else:
                request = {
                    **common, "purpose": "MODEL_QUALIFICATION",
                }
                if capability is not None:
                    try:
                        checked = revalidate(registry, capability, **request)
                        if type(checked) is not capability_type:
                            raise ValueError("NEWS capability type")
                        capability = checked
                    except Exception:
                        if issue_rights:
                            try:
                                revoke(registry, capability)
                            except Exception:
                                pass
                            with self._lock:
                                if self._source_bucket().get("news") is capability:
                                    self._source_bucket().pop("news", None)
                            capability = None
                        else:
                            capability = None
                if capability is None and issue_rights and callable(issuer):
                    capability = issuer(registry, **request)
                if type(capability) is capability_type and callable(revalidate):
                    checked = revalidate(registry, capability, **request)
                    if (
                        type(checked) is capability_type
                        and (getattr(checked, "qualification", None) == "SOURCE"
                             or daily_mode and personal_policy is not None
                             and getattr(checked, "qualification", None) == "PERSONAL_RESEARCH")
                        and getattr(checked, "configuration_digest", None)
                            == common["configuration_digest"]
                        and getattr(checked, "resource_binding_digest", None)
                            == common["resource_binding_digest"]
                        and getattr(checked, "qualified_scope_digest", None)
                            == common["qualified_scope_digest"]
                        and getattr(checked, "symbols", None) == common["symbols"]
                        and getattr(checked, "purpose", None) == "MODEL_QUALIFICATION"
                        and getattr(checked, "schema", None)
                            == equity_disclosures._STATIC_MODEL_RIGHTS_SCHEMA
                        and type(getattr(checked, "evidence_digest", None)) is str
                        and re.fullmatch(r"[0-9a-f]{64}", checked.evidence_digest)
                            is not None
                        and type(getattr(checked, "provider_contract_id", None)) is str
                        and bool(checked.provider_contract_id)
                        and getattr(checked, "_registry_ref", lambda: None)()
                            is registry
                        and type(getattr(checked, "revocation_generation", None)) is int
                        and (checked.revocation_generation > 0
                             or checked.qualification == "PERSONAL_RESEARCH" and checked.revocation_generation == 0)
                        and all(
                            type(getattr(checked, name, None)) is int
                            and getattr(checked, name) > 0
                            for name in ("source_generation", "rights_generation")
                        )
                    ):
                        with self._lock:
                            self._source_bucket()["news"] = checked
                        news_facts = {
                            "owner": "EquityDisclosureProviderRegistry",
                            "configuration_digest": common["configuration_digest"],
                            "resource_binding_digest": common["resource_binding_digest"],
                            "qualified_scope_digest": common["qualified_scope_digest"],
                            "symbols_digest": digest(list(common["symbols"])),
                            "probe_symbol": scope.probe_symbol,
                            "provider_contract_id": checked.provider_contract_id,
                            "source_generation": checked.source_generation,
                            "rights_generation": checked.rights_generation,
                            "revocation_generation": checked.revocation_generation,
                            "evidence_digest": checked.evidence_digest,
                            "qualification": checked.qualification,
                        }
                        if checked.qualification == "PERSONAL_RESEARCH":
                            from aq_next.paper_runtime_qualification import RuntimeQualificationDependency

                            details = {
                                "qualification": "PERSONAL_RESEARCH", "third_party_rights": "UNKNOWN",
                                "source_authorization": False, "decision_id": "D041",
                                "use": "LOCAL_LIMITED_OBSERVATION_OR_EXPLICIT_GAP",
                                "metadata_source_exchanges": ["SH", "SZ"],
                                "body_status": "NOT_FETCHED", "coverage_status": "UNKNOWN",
                            }
                            news = RuntimeQualificationDependency(
                                "news.source_rights", "PERSONAL_RESEARCH",
                                evidence_digest=digest([news_facts, details]),
                                evidence_details_json=json.dumps(details, sort_keys=True, separators=(",", ":")),
                            )
                        else:
                            news = _verified("news.source_rights", news_facts)
                    else:
                        if type(news_reason) is not str:
                            news_reason = "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
                else:
                    if type(news_reason) is not str:
                        news_reason = "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
        except Exception as exc:
            candidate = getattr(exc, "code", None)
            news_reason = (
                candidate if type(candidate) is str
                and candidate.startswith(("PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_", "PERSONAL_"))
                else "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
            )
        if news is None:
            news = _missing("news.source_rights", news_reason)
        return (*rows, news)

    def source_dependencies(
        self, *, resources, runtime, application, profile_lease, execution_policy,
    ) -> tuple[Any, ...]:
        """Pure status projection; never asks a source owner to issue rights."""
        return self._static_source_dependencies(
            resources, runtime, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
            issue_rights=False,
        )
    def _session_dependency(self, runtime):
        from aq_next.paper_runtime_qualification import _missing, _verified
        from aq_next.research.team_runtime import trusted_runtime_identity

        session_store = getattr(runtime, "_session_store", None)
        metadata = getattr(runtime, "_session_metadata", None)
        coordinator = getattr(runtime, "_coordinator", None)
        ledger = getattr(runtime, "_ledger", None)
        if session_store is None or type(metadata) is not dict or coordinator is None or ledger is None:
            return _missing("model.inference.session", "TEAM_RUNTIME_SESSION_REQUIRED")
        try:
            current = session_store.verify_context(
                ledger_state=ledger.snapshot(), strategy_version=runtime._strategy_version,
                jobs_path=coordinator.jobs_path,
            )
            identity = trusted_runtime_identity(current)
            if current != metadata:
                raise ValueError("session changed")
            return _verified("model.inference.session", identity)
        except Exception:
            return _missing("model.inference.session", "TEAM_RUNTIME_SESSION_INVALID")

    def _preflight(
        self, resources, application, profile_lease, execution_policy, *,
        issue_rights: bool = False, allow_transient_clock: bool = False,
        personal_current_research: bool = False,
    ):
        from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner, _dependency_satisfied
        owner = self._owner_ref()
        runtime = getattr(application, "_runtime", None)
        bound_application = self._application_ref() if self._application_ref is not None else None
        if (
            type(owner) is not _RuntimeQualificationOwner
            or resources is not self._resources_ref()
            or bound_application is not application
        ):
            return ("PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH",)
        if type(personal_current_research) is not bool:
            return ("PERSONAL_RESEARCH_PURPOSE_INVALID",)
        if personal_current_research:
            try:
                self._assert_personal_research_owner(resources, application, profile_lease)
            except Exception as exc:
                code = getattr(exc, "code", None)
                return (code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,159}", code)
                        else "PERSONAL_RESEARCH_POLICY_UNAVAILABLE",)
        try:
            from aq_next.persistence.profile_lease import ProfileLease

            if (
                type(profile_lease) is not ProfileLease
                or profile_lease.profile_root.resolve(strict=True) != self._profile
            ):
                return ("PAPER_RUNTIME_QUALIFICATION_LEASE_MISMATCH",)
            owner.assert_resources(resources)
            profile_lease.assert_owner()
            configuration = json.loads(owner._configuration_json)
            dependencies = owner._collect(
                resources=resources, lease=profile_lease, execution_policy=execution_policy,
                include_model_inference=False, _personal_admission_only=personal_current_research,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            return (code if type(code) is str else "PAPER_RUNTIME_QUALIFICATION_PREFLIGHT_FAILED",)
        required = [row for row in dependencies if self._preflight_required(row)]
        execution_consumer_failures = {
            row.reason_code for row in dependencies
            if row.key == "execution.consumers"
            and row.state != "VERIFIED"
            and row.reason_code
        }
        # _collect mirrors a failed execution-consumer identity check into the
        # generic resources key for full-runtime qualification. The probe still
        # checks owner.assert_resources above and keeps any independent
        # RESOURCES_CHANGED failure; it does not need dormant order consumers.
        required = [
            row for row in required
            if not (row.key == "resources" and row.reason_code in execution_consumer_failures)
        ]
        required = [row for row in required if row.key not in {
            "market.pit.source_rights", "news.source_rights",
        }]
        all_market = configuration.get("universe_mode") == "ALL_MARKET"
        if issue_rights and all_market:
            # Static scope rights are issued below, after every independent
            # route/grant/capacity/clock/phase/session/ledger check passes.
            # This avoids the READY-after-READY loop without opening any
            # reader before its owner has admitted the exact binding.
            required = [row for row in required if row.key != "research.scope"]
        if personal_current_research:
            # This admits preparation of a bounded task only. The task must
            # subsequently bind actual field/NEWS capabilities; neither a
            # partial source row nor this branch publishes execution readiness.
            required = [row for row in required if row.key != "research.scope"]
        if allow_transient_clock:
            required = [
                row for row in required
                if not (
                    row.key == "trusted_clock"
                    and row.reason_code in {
                        "PAPER_TRUSTED_CLOCK_REALIGNING",
                        "PAPER_TRUSTED_CLOCK_REFRESHING",
                    }
                )
            ]
        required.append(self._session_dependency(runtime))
        blockers = tuple(dict.fromkeys(
            row.reason_code or "PAPER_RUNTIME_QUALIFICATION_PREFLIGHT_FAILED"
            for row in required if not _dependency_satisfied(row)
        ))
        if blockers:
            return blockers
        if personal_current_research:
            return ()
        source_rows = self._static_source_dependencies(
            resources, runtime, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
            issue_rights=issue_rights,
        )
        if all_market:
            from aq_next.paper_runtime_qualification import _runtime_scope_dependency

            source_rows = (*source_rows, _runtime_scope_dependency(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                configuration=configuration, issue_rights=issue_rights,
            ))
        return tuple(dict.fromkeys(
            row.reason_code or "PAPER_RUNTIME_QUALIFICATION_PREFLIGHT_FAILED"
            for row in source_rows if not _dependency_satisfied(row)
        ))

    def _assert_personal_research_owner(self, resources, application, profile_lease):
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
        from aq_next.persistence.profile_lease import ProfileLease

        owner = self._owner_ref()
        if (owner is None or resources is not self._resources_ref()
                or type(application) is not PaperApplication
                or self._application_ref is None or self._application_ref() is not application
                or application._runtime_qualification_resources is not resources
                or resources._runtime_qualification_owner is not owner):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH")
        if (type(profile_lease) is not ProfileLease
                or application._profile_lease is not profile_lease
                or profile_lease.profile_root.resolve(strict=True) != self._profile):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LEASE_MISMATCH")
        profile_lease.assert_owner()
        from aq_next.data.personal_research_policy import _PolicyRefusal, _record_policy_refusal

        if owner._revoked:
            branch = _PolicyRefusal.OWNER_REVOKED
        elif owner._retired:
            branch = _PolicyRefusal.OWNER_RETIRED
        elif application._closed or application._closing:
            branch = _PolicyRefusal.APPLICATION_CLOSING
        else:
            branch = None
        if branch is not None:
            _record_policy_refusal(branch)
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REVOKED")
        check = resources.personal_research_policy_assert_current
        guard = resources.personal_research_dispatch_guard
        if (application._spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
                or not callable(check) or not callable(guard)):
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REQUIRED")
        if (check is not owner._resource_bindings["personal_research_policy_assert_current"]
                or guard is not owner._resource_bindings["personal_research_dispatch_guard"]):
            _record_policy_refusal(_PolicyRefusal.RESOURCE_BINDING)
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_POLICY_REVOKED")
        check()
        owner.binding(resources)
        return owner

    def inspect_personal_research_admission(
        self, *, resources, application, profile_lease, execution_policy,
    ):
        blockers = self._preflight(
            resources, application, profile_lease, execution_policy,
            personal_current_research=True,
        )
        return {
            "schema": "AQN-PERSONAL-RESEARCH-ADMISSION/1",
            "purpose": "PERSONAL_CURRENT_RESEARCH",
            "status": "NOT_READY" if blockers else "ADMISSIBLE",
            "reason_codes": list(blockers),
            "rights_status": "UNKNOWN", "execution_authority": False,
        }

    def prepare_paused_market_only_sources(self, *, resources, application, profile_lease, assert_current):
        """Issue the existing daily source capabilities for a paused analysis."""
        from aq_next.paper_runtime_qualification import _dependency_satisfied

        assert_current()
        if application._scheduler.status().get("plan_state") != "PAUSED" or application._auto_tick:
            _personal_failure("DAILY_OBSERVATION_REQUIRES_SAME_PAUSED_ACCOUNT")
        execution_policy = application._spec.policy
        blockers = self._preflight(
            resources, application, profile_lease, execution_policy, personal_current_research=True,
        )
        if blockers:
            return blockers[0]
        assert_current()
        rows = self._static_source_dependencies(
            resources, application._runtime, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, issue_rights=True, daily_market_only=True,
        )
        assert_current()
        return next((row.reason_code or "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
                     for row in rows if not _dependency_satisfied(row)), None)

    def prepare_personal_research_sources(
        self, *, resources, application, profile_lease, execution_policy,
        assert_current, assert_wait_current, instrument_ids, request_id, clock,
        deadline_monotonic, news_preparation=None,
    ):
        """Prepare original source uses inside the existing bounded refresh."""
        from threading import current_thread
        from time import monotonic
        from aq_next.paper_runtime_qualification import _runtime_scope_dependency

        owner = self._assert_personal_research_owner(resources, application, profile_lease)
        if (not callable(assert_current) or not callable(assert_wait_current)
                or application._source_refresh_running is not True
                or application._source_refresh_dispatch_claimed
                and current_thread() is not application._source_thread):
            _personal_failure("PERSONAL_RESEARCH_SOURCE_REFRESH_OWNER_REQUIRED")

        def check():
            assert_current()
            self._assert_personal_research_owner(resources, application, profile_lease)
            # The collector legitimately overlaps an in-flight automatic
            # research run: _active_runs contains that run's permit while this
            # thread holds no permit of its own. Concurrent collection must not
            # revoke it, and the run must not block collection.
            self._personal_control(application, concurrent_research=True)

        def listing_check():
            check()
            if monotonic() >= deadline_monotonic:
                _personal_failure("PERSONAL_RESEARCH_SOURCE_PREPARATION_DEADLINE")

        listing_check()
        listing = resources._prepare_personal_listing_observation(
            application=application, profile_lease=profile_lease,
            assert_current=listing_check, assert_wait_current=assert_wait_current,
        )
        listing_check()
        rows = list(self._static_source_dependencies(
            resources, application._runtime, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, issue_rights=True,
        ))
        configuration = json.loads(owner._configuration_json)
        if configuration.get("universe_mode") == "ALL_MARKET":
            rows.append(_runtime_scope_dependency(
                resources=resources, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy, configuration=configuration, issue_rights=True,
            ))
        check()
        news_arguments = dict(application=application, profile_lease=profile_lease,
            instrument_ids=instrument_ids, request_id=request_id, clock=clock,
            assert_current=check, assert_wait_current=assert_wait_current)
        news = (resources._prepare_personal_news_observation(
            **news_arguments, deadline_monotonic=deadline_monotonic,
        ) if news_preparation is None else resources.restore_personal_news_preparation(
            **news_arguments, news_preparation=news_preparation,
        ))
        # The bounded NEWS helper preserves receipts obtained before expiry.
        # Do not discard its checkpoint at the deadline; revocation still raises.
        check()
        return {
            "schema": "AQN-PERSONAL-RESEARCH-SOURCE-PREPARATION/1",
            "status": "PREPARED", "qualification": "PERSONAL_RESEARCH",
            "rights_status": "UNKNOWN", "execution_authority": False,
            "listing_observation": listing, "dependencies": [row.as_dict() for row in rows],
            "news_preparation": news,
        }

    @staticmethod
    def _personal_control(application, *, require_automatic=False, expected_permit=None,
                          source_refresh_barrier=True, concurrent_research=False):
        from aq_next.paper_application import _AutomaticPermitGate
        from aq_next.paper_scheduler import PaperScheduler
        from aq_next.persistence.ledger import LedgerError, PaperLedgerStore

        gate = application._intervention_gate
        scheduler = application._scheduler
        runtime = application._runtime
        if (type(gate) is not _AutomaticPermitGate or type(scheduler) is not PaperScheduler
                or runtime._automatic_permit_gate is not gate
                or runtime._emergency_control_owner is not scheduler):
            _personal_failure("PERSONAL_RESEARCH_CONTROL_OWNER_INVALID")
        runtime._assert_runtime_active()
        runtime._assert_emergency_stop_clear()
        status = scheduler.status()
        state = runtime._ledger.snapshot()
        pending_keys = state.get("timing_pending")
        current_pending_key = None
        if (type(runtime._ledger) is PaperLedgerStore
                and type(pending_keys) is list and len(pending_keys) == 1):
            current_pending_key = runtime._ledger._current_pending_durability_observation_key()
        pending_is_current_observation = (
            type(pending_keys) is list
            and (
                not pending_keys
                or (
                    len(pending_keys) == 1
                    and type(pending_keys[0]) is str
                    and current_pending_key == pending_keys[0]
                )
            )
        )
        if (status.get("plan_state") != "ACTIVE" or status.get("process_state") != "RUNNING"
                or state.get("hard_lock") or not pending_is_current_observation
                or application._host_recovery_pending()
                or getattr(application, "_risk_recovery_error", None)
                or getattr(application, "_close_research_quiesced", False)):
            _personal_failure("PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE")
        permit = gate.current_permit()
        try:
            gate._assert_personal_control_current(
                permit, require_automatic=require_automatic, expected_permit=expected_permit,
                concurrent_research=concurrent_research,
            )
        except LedgerError as exc:
            _personal_failure(exc.code)
        # The independent collector runs on its own thread while model-backed
        # research is in flight; the worker contracts pin that concurrency. A
        # collector observation must not revoke a permit that is issuing or
        # revalidating evidence. Only the order-submitting execution path
        # requires the collector to be quiescent before account state moves.
        if (require_automatic and source_refresh_barrier
                and (application._source_refresh_running
                     or application._source_refresh_dispatch_claimed)):
            _personal_failure("PERSONAL_RESEARCH_SOURCE_REFRESH_ACTIVE")
        return permit, state["version"]

    def _personal_resolution(self, resources, application, snapshot, task,
                             evidence, evidence_refs, requested_instrument_ids, selections):
        from aq_next.data.snapshots import Snapshot, SourceOrigin
        from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT, SnapshotModelInputRegistry
        from aq_next.research.decision_pipeline import ResearchTask
        from aq_next.runtime import _ResearchRuntime

        runtime = application._runtime
        if (type(snapshot) is not Snapshot or snapshot.source.origin is not SourceOrigin.OBSERVED_FREE
                or type(task) is not ResearchTask or task.decision_schema_version != 2
                or type(requested_instrument_ids) is not tuple or not 1 <= len(requested_instrument_ids) <= 8
                or requested_instrument_ids != task.instrument_ids
                or len(set(requested_instrument_ids)) != len(requested_instrument_ids)
                or type(evidence) is not dict or type(evidence_refs) is not tuple
                or evidence_refs != task.evidence_refs or len(set(evidence_refs)) != len(evidence_refs)
                or task.snapshot_id != runtime._snapshot_ref(snapshot)
                or task.strategy_version != runtime._strategy_version
                or task.data_origin != SourceOrigin.OBSERVED_FREE.value):
            _personal_failure("PERSONAL_RESEARCH_TASK_BINDING_INVALID")
        runtime._verify_issued_snapshot(snapshot)
        at, expiry = self._as_instant(task.created_at), self._as_instant(task.expires_at)
        reading = resources.ledger_clock.commit_reading()
        if (snapshot.knowledge_cutoff > snapshot.snapshot_at or snapshot.snapshot_at > at
                or at > reading.lower or expiry <= reading.upper or expiry <= at):
            _personal_failure("PERSONAL_RESEARCH_TASK_TIME_INVALID")
        scope, _ = self._model_probe_scope(
            resources, application=application, profile_lease=application._profile_lease,
            execution_policy=application._spec.policy,
        )
        allowed = {"CN." + symbol.split(".")[1] + "." + symbol.split(".")[0] for symbol in scope.symbols}
        if not set(requested_instrument_ids).issubset(allowed):
            _personal_failure("PERSONAL_RESEARCH_TASK_SCOPE_INVALID")
        if selections != _ResearchRuntime._personal_model_input_selections(snapshot, requested_instrument_ids):
            _personal_failure("PERSONAL_RESEARCH_INPUT_SELECTION_INVALID")
        registry = resources.snapshot_model_input_registry
        if type(registry) is not SnapshotModelInputRegistry:
            _personal_failure("PERSONAL_RESEARCH_INPUT_OWNER_INVALID")
        resolution = registry.resolve(
            application=application, snapshot_id=snapshot.snapshot_id, content_hash=snapshot.content_hash,
            knowledge_cutoff=snapshot.knowledge_cutoff, snapshot_knowledge_cutoff=snapshot.knowledge_cutoff,
            selections=selections, required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=1,
        )
        if resolution.capability is None:
            _personal_failure("PERSONAL_RESEARCH_INPUT_NOT_AVAILABLE")
        expected, refs = _ResearchRuntime._personal_snapshot_evidence(snapshot, requested_instrument_ids, resolution)
        expected, refs = runtime._append_formal_news_evidence(snapshot, requested_instrument_ids, expected, refs)
        positions, position_refs = runtime._position_evidence(snapshot, requested_instrument_ids, now=at)
        expected["entries"].extend(positions)
        refs += position_refs
        if evidence != expected or evidence_refs != refs:
            _personal_failure("PERSONAL_RESEARCH_TASK_EVIDENCE_INVALID")
        return resolution

    @contextmanager
    def personal_research_task_context(
        self, *, resources, application, profile_lease, execution_policy, task, snapshot,
        evidence, evidence_refs, requested_instrument_ids, model_input_selections,
    ):
        if getattr(self._personal_execution, "current", None) is not None:
            _personal_failure("PERSONAL_TASK_EXECUTION_ALREADY_ACTIVE")
        self._personal_execution.completed = None
        blockers = self._preflight(resources, application, profile_lease, execution_policy,
                                   personal_current_research=True)
        if blockers:
            _personal_failure(blockers[0])
        owner = self._assert_personal_research_owner(resources, application, profile_lease)
        automatic_permit, version = self._personal_control(
            application, require_automatic=True, source_refresh_barrier=False,
        )
        resolution = self._personal_resolution(
            resources, application, snapshot, task, evidence, evidence_refs,
            requested_instrument_ids, model_input_selections,
        )
        gate, epoch = self._control_state(application)
        scope = self._issue_permit(
            owner=owner, resources=resources, application=application, profile_lease=profile_lease,
            task=task, snapshot=snapshot, evidence=evidence, control_gate=gate, control_epoch=epoch,
        )
        permit = _PersonalResearchTaskPermit(
            lifecycle=self, scope=scope, task=task, evidence=evidence, evidence_refs=evidence_refs,
            resolution=resolution, selections=model_input_selections, automatic_permit=automatic_permit,
            ledger_version=version, _token=_PERSONAL_TASK_TOKEN,
        )
        completed = False
        try:
            permit.assert_current()
            yield permit
            permit.assert_current()
            completed = permit._context is not None and permit._binding_json is not None
        finally:
            # Revoke only this operation. Never clear another task or publish a
            # complete five-role qualification from a personal research result.
            with self._lock:
                if self._active_permit is scope:
                    self._permit_epoch += 1
                    self._active_permit = None
                    self._active_binding_hash = None
                    if completed:
                        # Final Team/Session records are written by Runtime after
                        # this scope exits. Retain provenance only, for one later
                        # same-thread verification; this is not execution authority.
                        self._personal_execution.completed = (permit, self._permit_epoch)

    def _personal_scheduled_task(self, application, task):
        from dataclasses import asdict
        from threading import get_ident
        from aq_next.paper_scheduler import ScheduledPaperResearch

        scheduler = application._scheduler
        if (type(task) is not ScheduledPaperResearch or task.mode != "PAPER_RESEARCH"
                or scheduler._callback_thread_id != get_ident()
                or scheduler._team_reference_access_blocked):
            _personal_failure("PERSONAL_TASK_EXECUTION_SCHEDULE_NOT_CURRENT")
        verified = scheduler._read_verified()
        record = verified["tasks"].get(task.task_key)
        if (type(record) is not dict or record.get("status") != "RUNNING"
                or record.get("finished_at") is not None or record.get("outcome") is not None
                or any(record.get(key) != value for key, value in asdict(task).items() if key != "mode")):
            _personal_failure("PERSONAL_TASK_EXECUTION_SCHEDULE_NOT_CURRENT")
        manifest = scheduler.schedule_manifest_for_task(
            task_key=task.task_key, schedule_id=task.schedule_id,
            manifest_version=task.manifest_version, manifest_digest=task.manifest_digest,
            scheduled_for=task.scheduled_for,
        )
        if (manifest.calendar_id != task.calendar_id
                or manifest.daily_scope_binding_json != task.daily_scope_binding_json):
            _personal_failure("PERSONAL_TASK_EXECUTION_SCHEDULE_NOT_CURRENT")
        if task.preset_activation_binding is not None:
            scheduler.assert_preset_activation_current(task.preset_activation_binding)
        # The runner already checked the bounded start/decision observation
        # before research_snapshot.  Here the verified RUNNING journal entry
        # binds that original claim; current trust, revocation and task expiry
        # are checked by the execution capability's fresh revalidation.
        return tuple(verified["head"]), manifest

    @staticmethod
    def _personal_selected_policy(application, task, view):
        """Read the already-approved original selection; never bind a policy."""
        from aq_next.runtime import _fingerprint
        from aq_next.persistence.ledger import canonical
        from aq_next.paper_account_config import _parse_body, _preset_policy_risk_terms
        from aq_next.data.paper_daily_source_consumer import _bound_daily_valuation_policy

        root, ledger = application._spec, application._runtime._ledger
        approved = root.policy
        if task.preset_activation_binding is not None:
            projection = application._resolve_preset_configuration(task.preset_activation_binding)
            body = _parse_body((canonical(projection["configuration"]) + "\n").encode("utf-8"))
            if (body["digest"] != task.preset_activation_binding["configuration_digest"]
                    or body["schema"] != "AQN-PAPER-ACCOUNT-CONFIG/7"
                    or body["account_id"] != root.account_id
                    or body["strategy_version"] != application._runtime._strategy_version):
                _personal_failure("PERSONAL_TASK_EXECUTION_POLICY_CHANGED")
            approved = _bound_daily_valuation_policy(ledger, root.policy, ledger.policies.get(body["policy_id"]))
            if approved.manifest() != body["daily_execution_bundle"]["policy_manifest"]:
                _personal_failure("PERSONAL_TASK_EXECUTION_POLICY_CHANGED")
        chosen = approved
        if view is not None:
            context = application._resolve_daily_scope_task_context(task)
            chosen = context.scope.policy
            if (task.preset_activation_binding is not None
                    and _preset_policy_risk_terms(approved.manifest()) != _preset_policy_risk_terms(chosen.manifest())):
                from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy

                chosen = _rebuild_daily_scope_risk_policy(context.scope, approved, root_policy=root.policy)
        registered = ledger.policies.get(chosen.policy_id)
        if (registered is None or type(registered) is not type(chosen)
                or registered.manifest() != chosen.manifest()
                or ledger.snapshot().get("policy_bindings", {}).get(chosen.policy_id) != canonical(chosen.manifest())):
            _personal_failure("PERSONAL_TASK_EXECUTION_POLICY_CHANGED")
        return registered, _fingerprint(registered.manifest())

    @staticmethod
    def _personal_execution_inputs(permit, resources):
        from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT
        from aq_next.data.equity_disclosures import QualifiedNewsDispatchCapability, REQUIRED_LOCAL_USES
        from aq_next.research.team import required_evidence_unavailable

        resolution, context = permit._resolution, permit._context
        if (context is None or permit._binding_json is None
                or resolution.capability is None
                or resolution.capability._registry is not resources.snapshot_model_input_registry):
            _personal_failure("PERSONAL_TASK_EXECUTION_INPUTS_REQUIRED")
        resolution.capability.revalidate_for_dispatch(payload=resolution.as_dict(), required_uses=(LOCAL_MODEL_INPUT,))
        binding, evidence = json.loads(permit._binding_json), json.loads(permit._evidence_json)
        router, news = context.runner._role_router, context.runner.news_dispatch_capability
        if (type(news) is not QualifiedNewsDispatchCapability
                or news is not router.news_dispatch_capability
                or news.registry is not resources.equity_disclosure_registry
                or news.instrument_ids != permit._task.instrument_ids
                or news.required_uses != tuple(sorted(REQUIRED_LOCAL_USES))
                or context.binding != binding or router._binding != binding):
            _personal_failure("PERSONAL_TASK_EXECUTION_INPUTS_CHANGED")
        news.validate_evidence(evidence, binding_hash=binding["binding_hash"])
        news.revalidate_for_dispatch(binding_hash=binding["binding_hash"])
        sufficient = set()
        for instrument_id, encoded in news._resolution_json:
            value = json.loads(encoded).get("personal_observation", {})
            if (value.get("schema_id") == "AQN-CNINFO-PERSONAL-OBSERVATION/2"
                    and value.get("request_observation", {}).get("task_sufficiency") == "SUFFICIENT"):
                sufficient.add(instrument_id)
        if sufficient != set(permit._task.instrument_ids):
            _personal_failure("PERSONAL_TASK_EXECUTION_NEWS_INSUFFICIENT")
        missing = required_evidence_unavailable(evidence, permit._task.instrument_ids, news.knowledge_cutoff)
        # Empty CNInfo observation stays COVERAGE_GAP/UNKNOWN. Only the exact
        # owner-verified V2 task sufficiency can satisfy this personal task.
        if any(row["kind"] != "NEWS_ANNOUNCEMENT" or row["instrument_id"] not in sufficient for row in missing):
            _personal_failure("PERSONAL_TASK_EXECUTION_INPUTS_INSUFFICIENT")
        return news

    @staticmethod
    def _personal_result_book_context(capability, book):
        """Factual inputs to the existing receipt verifier, never a Source view."""
        from aq_next.persistence.ledger import TERMINAL, canonical_instrument_identity
        from aq_next.runtime import _fingerprint

        task = capability.task
        held = sorted({canonical_instrument_identity(lot["instrument_id"])
                       for lot in book["lots"] if lot["quantity"] > 0})
        live = sorted((key, canonical_instrument_identity(row["terms"]["instrument_id"]))
                      for key, row in book["orders"].items() if row["state"] not in TERMINAL)
        symbols = [item.split(".")[2] + "." + item.split(".")[1] for item in capability._permit._task.instrument_ids]
        initial = json.loads(capability._proof.initial_book_json)
        read_ids = {canonical_instrument_identity(lot["instrument_id"]) for lot in initial["lots"] if lot["quantity"] > 0}
        read_ids.update(canonical_instrument_identity(row["terms"]["instrument_id"])
                        for row in initial["orders"].values() if row["state"] not in TERMINAL)
        return {
            "schema_id": "AQN-PERSONAL-TASK-RESULT-BOOK/1", "task_key": task.task_key,
            "schedule_id": task.schedule_id, "manifest_version": task.manifest_version,
            "manifest_digest": task.manifest_digest, "daily_scope_binding_json": task.daily_scope_binding_json,
            "root_configuration_digest": capability.configuration_digest,
            "business_symbols": symbols,
            "read_symbols": sorted(set(symbols) | {item.split(".")[2] + "." + item.split(".")[1] for item in read_ids}),
            "held_instrument_ids": held,
            "live_order_instruments": [{"order_id": key, "instrument_id": item} for key, item in live],
            "task_clock_identity": [task.clock_lower, task.clock_upper, task.clock_origin],
            "scheduler_head": list(capability._scheduler_head),
            "ledger_version": book["version"], "ledger_state_digest": _fingerprint(book),
        }

    def _personal_execution_book_current(self, capability):
        from aq_next.daily_scope_source import (
            DailyScopeSourceViewError, _assert_completed_result_registration,
            _assert_research_result_registration, _verified_result_acceptances,
            current_daily_scope_source_view,
        )
        from aq_next.daily_scope_result_receipts import validate_daily_scope_result_receipts
        from aq_next.persistence.ledger import PaperLedgerStore

        task = capability.task
        runtime = capability.application._runtime
        source_view = capability._source_view
        current_view = current_daily_scope_source_view(capability.execution_consumers[1])
        if task.daily_scope_binding_json is None:
            # A root personal task has no daily batch. Keep that path strictly
            # viewless instead of disguising its personal capability as a
            # DailyScopeSourceView. Its Runtime-issued proof and exact Snapshot
            # are checked by the common registration predicate; the current
            # Session chain and Ledger receipts below remain mandatory.
            if source_view is not None or current_view is not None:
                _personal_failure("PERSONAL_TASK_EXECUTION_SCOPE_CHANGED")
            try:
                result = _assert_research_result_registration(
                    runtime,
                    task_key=task.task_key,
                    proof=capability._proof,
                    expected_ledger_version=capability._permit._ledger_version,
                    expected_snapshot=capability._permit._scope._snapshot,
                )
            except DailyScopeSourceViewError:
                _personal_failure("PERSONAL_TASK_EXECUTION_RESULT_INVALID")
        else:
            # A selected daily task keeps its original scoped proof. The helper
            # below still demands the exact live batch, task, view, snapshot,
            # and result; a personal capability is never a substitute view.
            resources = capability._permit._scope._resources_ref()
            if (
                source_view is None or current_view is not source_view
                or source_view.application is not capability.application
                or source_view.resources is not resources
                or source_view.owner is not capability.execution_consumers[1]
                or source_view.task is not task
                or source_view.purpose != "RESEARCH_TASK"
            ):
                _personal_failure("PERSONAL_TASK_EXECUTION_SCOPE_CHANGED")
            execution = source_view._completed_result_execution
            proof = capability._proof
            if (
                execution is None
                or execution.result is not proof.result
                or execution.result_fingerprint != proof.result_fingerprint
                or execution.snapshot_binding is not proof.snapshot_binding
                or execution.snapshot_binding_fingerprint != proof.snapshot_binding_fingerprint
            ):
                _personal_failure("PERSONAL_TASK_EXECUTION_SCOPE_CHANGED")
            result = _assert_completed_result_registration(source_view, execution)
            source_view.assert_current()
            return
        acceptances, preparations = _verified_result_acceptances(capability, capability._proof, result)
        initial = json.loads(capability._proof.initial_book_json)
        ledger = capability.application._runtime._ledger
        pending_observation = (
            ledger._current_pending_durability_observation()
            if type(ledger) is PaperLedgerStore else None
        )
        if pending_observation is None:
            current = ledger.snapshot()
            if current.get("timing_pending") or "pending_commit" in current or "pending_changes" in current:
                _personal_failure("DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT")
        else:
            self._personal_pending_result_order_current(
                capability, result, pending_observation,
            )
            current = pending_observation["before_book"]
        validate_daily_scope_result_receipts(
            initial_book=initial, current_book=current,
            original_context=self._personal_result_book_context(capability, initial),
            current_context=self._personal_result_book_context(capability, current),
            result_id=result.result_id, result_task_id=result.task.task_id,
            result_ledger_version=result.ledger_version,
            intents=tuple({"instrument_id": item.instrument_id, "action": item.action} for item in result.intents),
            acceptances=acceptances, preparations=preparations,
        )

    @staticmethod
    def _personal_pending_result_order_current(capability, result, observation):
        """Allow only this result's Ledger-proven ACCEPT delta before Session receipt."""
        from aq_next.persistence.ledger import canonical

        try:
            task_id = result.task.task_id
            task_key = capability.task.task_key
            proof = observation["proof"]
            request = observation["request"]
            receipt = observation["result"]
            before = observation["before_state"]
            current = observation["current_state"]
            payload = request["payload"]
            terms = payload["terms"]
            instrument_id = terms["instrument_id"]
            matching_intents = [
                item for item in result.intents if item.instrument_id == instrument_id
            ]
            intent = matching_intents[0] if len(matching_intents) == 1 else None
            expected_key = "intent-" + hashlib.sha256(
                (task_id + ":" + instrument_id).encode("utf-8")
            ).hexdigest()
            expected_side = {
                "BUY": "BUY", "ADD": "BUY", "REDUCE": "SELL", "EXIT": "SELL",
            }.get(getattr(intent, "action", None))
            expected_order_id = "O-" + hashlib.sha256(
                expected_key.encode("utf-8")
            ).hexdigest()[:24]
            before_orders = before["orders"]
            current_orders = current["orders"]
            order = current_orders.get(expected_order_id)
            current_clock_lower = datetime.fromisoformat(current["last_clock_lower"])
            current_clock_upper = datetime.fromisoformat(current["last_clock_upper"])
            prior_clock_lower = (
                datetime.fromisoformat(before["last_clock_lower"])
                if type(before.get("last_clock_lower")) is str else None
            )
            prior_clock_upper = (
                datetime.fromisoformat(before["last_clock_upper"])
                if type(before.get("last_clock_upper")) is str else None
            )
            expected_upper_history_unknown = before.get("clock_upper_history_unknown")
            if "last_clock_lower" in before and "last_clock_upper" not in before:
                expected_upper_history_unknown = True
            upper_history_matches = (
                current.get("clock_upper_history_unknown") is expected_upper_history_unknown
                if "clock_upper_history_unknown" in before
                or ("last_clock_lower" in before and "last_clock_upper" not in before)
                else "clock_upper_history_unknown" not in current
            )
            valid = (
                type(task_id) is str and task_id
                and task_id == task_key
                and capability._proof.result is result
                and type(instrument_id) is str and intent is not None
                and getattr(intent, "instrument_id", None) == instrument_id
                and expected_side is not None
                and terms.get("side") == expected_side
                and proof._ledger is capability.application._runtime._ledger
                and proof._profile_lease is capability.application._profile_lease
                and observation.get("key") == expected_key
                and proof._key == expected_key
                and proof._action == "ACCEPT"
                and payload.get("action") == "ACCEPT"
                and request.get("expected_version") == before.get("version")
                and proof._expected_version == before.get("version")
                and current.get("version") == before.get("version") + 1
                and proof._command_version == current.get("version")
                and receipt.get("state") == "ACCEPTED"
                and receipt.get("timing_status") == "VERIFIED"
                and receipt.get("version") == current.get("version")
                and receipt.get("order_id") == expected_order_id
                and receipt.get("durable_at_upper") == current.get("last_clock_upper")
                and current_clock_lower <= current_clock_upper
                and (prior_clock_lower is None or current_clock_lower >= prior_clock_lower)
                and (prior_clock_upper is None or current_clock_upper >= prior_clock_upper)
                and upper_history_matches
                and type(before_orders) is dict and type(current_orders) is dict
                and set(current_orders) - set(before_orders) == {expected_order_id}
                and all(current_orders.get(key) == value for key, value in before_orders.items())
                and type(order) is dict
                and order.get("state") == "ACCEPTED"
                and order.get("terms") == terms
                and canonical({
                    key: value for key, value in before.items()
                    if key not in {
                        "version", "orders", "last_clock_lower",
                        "last_clock_upper", "clock_upper_history_unknown",
                    }
                }) == canonical({
                    key: value for key, value in current.items()
                    if key not in {
                        "version", "orders", "last_clock_lower",
                        "last_clock_upper", "clock_upper_history_unknown",
                    }
                })
            )
        except (AttributeError, KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            _personal_failure("DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT")

    @contextmanager
    def personal_completed_task_execution_context(
        self, *, resources, application, profile_lease, execution_policy,
        scheduled_task, result, snapshot,
    ):
        from aq_next.runtime import RuntimeResearchResult, _fingerprint, _research_result_fingerprint
        from aq_next.providers.budgeted import BudgetedModelClient
        from aq_next.paper_runtime_qualification import _verified, _model_usage_writer_dependency
        from aq_next.daily_scope_source import current_daily_scope_source_view
        from aq_next.data.paper_daily_source_consumer import daily_source_static_binding, _current_rights

        tls = self._personal_execution
        if getattr(tls, "current", None) is not None:
            _personal_failure("PERSONAL_TASK_EXECUTION_ALREADY_ACTIVE")
        completed = getattr(tls, "completed", None)
        if type(completed) is not tuple or len(completed) != 2:
            _personal_failure("PERSONAL_TASK_EXECUTION_COMPLETED_PERMIT_REQUIRED")
        permit, epoch = completed
        if (type(result) is not RuntimeResearchResult or result.task is not permit._task
                or snapshot is not permit._scope._snapshot
                or getattr(scheduled_task, "task_key", None) != result.task.task_id
                or result.team_run_id != permit._scope._run_id
                or result.team_binding_hash != json.loads(permit._binding_json)["binding_hash"]
                or result.ledger_version != permit._ledger_version or epoch != self._permit_epoch):
            _personal_failure("PERSONAL_TASK_EXECUTION_RESULT_INVALID")
        owner = self._assert_personal_research_owner(resources, application, profile_lease)
        runtime = application._runtime
        _automatic, version = self._personal_control(application, require_automatic=True, expected_permit=permit._automatic_permit)
        if (version != result.ledger_version or runtime._ledger.snapshot().get("new_enabled") is not True
                or runtime._automatic_result_permits.get(result.result_id) != permit._automatic_permit.run_id):
            _personal_failure("PERSONAL_TASK_EXECUTION_ACCOUNT_CHANGED")
        consumers = owner._daily_execution_consumers_binding(
            resources=resources, application=application, profile_lease=profile_lease, execution_policy=execution_policy,
        )
        head, _manifest = self._personal_scheduled_task(application, scheduled_task)
        view = current_daily_scope_source_view(consumers[1])
        if (scheduled_task.daily_scope_binding_json is None and view is not None
                or scheduled_task.daily_scope_binding_json is not None and (
                    view is None or view.application is not application or view.task is not scheduled_task
                    or view.resources is not resources or view.purpose != "RESEARCH_TASK"
                    or view._completed_result_execution is None or view._completed_result_execution.result is not result)):
            _personal_failure("PERSONAL_TASK_EXECUTION_SCOPE_CHANGED")
        policy, policy_digest = self._personal_selected_policy(application, scheduled_task, view)
        source_spec = view.spec if view is not None else application._spec
        source_binding = daily_source_static_binding(consumers[1], source_spec)
        instruments = tuple(sorted(result.task.instrument_ids))
        rights = tuple(_current_rights(consumers[1], source_spec, instruments, purpose=purpose)
                       for purpose in ("DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"))
        news = self._personal_execution_inputs(permit, resources)
        binding = json.loads(permit._binding_json)
        context, store = permit._context, runtime._session_store
        if (context.record_store is not resources.research_team_record_store
                or runtime._team_record_store is not context.record_store):
            _personal_failure("PERSONAL_TASK_EXECUTION_JOURNAL_CHANGED")
        meta, rows, session_head, _previous = store._read_verified()
        row = next((row for row in rows if row[0] == "research:" + result.result_id and row[1] == "RESEARCH"), None)
        if row is None:
            _personal_failure("PERSONAL_TASK_EXECUTION_SESSION_REQUIRED")
        decoded, fingerprint = runtime._decode_persisted_research(meta, row[2], row[2]["binding"], row[3])
        if (decoded != result or fingerprint != _research_result_fingerprint(result)
                or runtime._issued_results.get(result.result_id) != fingerprint):
            _personal_failure("PERSONAL_TASK_EXECUTION_RESULT_INVALID")
        router = context.runner._role_router
        clients = []
        for request in context.record_store.list_requests(result.team_run_id):
            attempt = next(item for item in request["attempts"]
                           if item["start"]["attempt_id"] == request["result"]["selected_attempt_id"])
            route_digest = attempt["start"]["route_digest"]
            client = router._clients.get(route_digest)
            if (type(client) is not BudgetedModelClient
                    or resources.research_team_runner_factory._route_clients.get(route_digest) is not client):
                _personal_failure("PERSONAL_TASK_EXECUTION_MODEL_OWNER_CHANGED")
            clients.append((request["request"]["role_id"], request["request"]["request_id"], route_digest, client))
        usage_stores = [client.budget_store for _role, _request, _route, client in clients]
        if _model_usage_writer_dependency(usage_stores, profile=self._profile, required_routes=len(clients)).state != "VERIFIED":
            _personal_failure("PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED")
        usage_store = usage_stores[0]
        if not self._validate_run_receipt(
            store=context.record_store, task=result.task, binding=binding, final_id=result.result_id,
            usage_store=usage_store, usage_grant_id=binding["usage_grant"]["grant_id"],
            profile_lease=profile_lease, personal_task=True,
        ):
            _personal_failure("PERSONAL_TASK_EXECUTION_WIRE_RECEIPTS_INVALID")
        snapshot_binding = runtime._result_snapshot_bindings.get(result.result_id)
        if type(snapshot_binding) is not dict:
            _personal_failure("PERSONAL_TASK_EXECUTION_RESULT_INVALID")
        proof = _PersonalCompletedResultProof(
            result, fingerprint, snapshot_binding, _fingerprint(snapshot_binding),
            json.dumps(runtime._ledger.snapshot(), sort_keys=True, separators=(",", ":"), ensure_ascii=False),
            meta["session_id"], meta["profile_binding"], tuple(session_head),
        )
        dependencies = (
            _verified("personal.task.completed", {"task_id": result.task.task_id, "run_id": result.team_run_id,
                      "result_id": result.result_id, "team_binding_hash": result.team_binding_hash}),
            _verified("personal.task.local_inputs", {"payload_digest": digest(permit._resolution.as_dict()),
                      "required_uses": ["LOCAL_MODEL_INPUT"], "rights_status": "UNKNOWN"}),
            _verified("personal.task.news", {"evidence_digest": news.evidence_digest,
                      "task_sufficiency": "SUFFICIENT", "coverage_status": "UNKNOWN", "rights_status": "UNKNOWN"}),
        )
        capability = _PersonalTaskExecutionCapability(
            _token=_PERSONAL_EXECUTION_TOKEN, _lifecycle=self, _permit=permit, _epoch=epoch,
            _scheduled_task=scheduled_task, _proof=proof, _policy=policy, _source_view=view,
            _source_binding_json=json.dumps(source_binding, sort_keys=True), _rights=rights, _scheduler_head=head,
            _route_clients=tuple(clients), _usage_store=usage_store,
            task_id=result.task.task_id, run_id=result.team_run_id, snapshot_id=snapshot.snapshot_id,
            snapshot_hash=snapshot.content_hash, account_id=permit._scope._account_id,
            configuration_digest=permit._scope._configuration_digest, policy_id=policy.policy_id,
            policy_digest=policy_digest, source_revision=source_binding["source_revision"],
            execution_consumers=consumers, dependencies=dependencies,
            owner_generation=owner._generation, expires_at=result.task.expires_at,
        )
        tls.completed = None
        tls.current, tls.clock_generation = capability, permit._scope._clock_generation
        try:
            self.revalidate_personal_task_execution(capability, resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy)
            yield capability
            self.revalidate_personal_task_execution(capability, resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy)
        finally:
            tls.current = None

    def current_personal_task_execution_capability(self, *, resources, application):
        capability = getattr(self._personal_execution, "current", None)
        if capability is not None and (resources is not self._resources_ref() or capability.application is not application):
            _personal_failure("PERSONAL_TASK_EXECUTION_OWNER_MISMATCH")
        return capability

    def revalidate_personal_task_execution(
        self, capability, *, resources, application, profile_lease, execution_policy, task_id=None, intent=None,
    ):
        from aq_next.daily_scope_source import current_daily_scope_source_view
        from aq_next.data.paper_daily_source_consumer import daily_source_static_binding, _current_rights
        from aq_next.providers.budgeted import BudgetKind
        from aq_next.paper_runtime_qualification import _model_usage_writer_dependency

        if (type(capability) is not _PersonalTaskExecutionCapability or capability._lifecycle is not self
                or getattr(self._personal_execution, "current", None) is not capability
                or capability._epoch != self._permit_epoch):
            _personal_failure("PERSONAL_TASK_EXECUTION_CAPABILITY_REVOKED")
        if (task_id is not None and task_id != capability.task_id
                or intent is not None and not any(intent is item for item in capability._proof.result.intents)):
            _personal_failure("PERSONAL_TASK_EXECUTION_INTENT_MISMATCH")
        permit, scope = capability._permit, capability._permit._scope
        owner = self._assert_personal_research_owner(resources, application, profile_lease)
        self._personal_control(application, require_automatic=True, expected_permit=permit._automatic_permit)
        if (application._runtime._ledger.snapshot().get("new_enabled") is not True
                or application._runtime._automatic_result_permits.get(capability._proof.result.result_id)
                != permit._automatic_permit.run_id):
            _personal_failure("PERSONAL_TASK_EXECUTION_ACCOUNT_CHANGED")
        consumers = owner._daily_execution_consumers_binding(
            resources=resources, application=application, profile_lease=profile_lease, execution_policy=execution_policy,
        )
        if any(current is not bound for current, bound in zip(consumers, capability.execution_consumers)):
            _personal_failure("PERSONAL_TASK_EXECUTION_CONSUMERS_CHANGED")
        self._assert_permit_locked(scope, resources, application, profile_lease,
            task=permit._task, binding=json.loads(permit._binding_json), snapshot=scope._snapshot,
            evidence=json.loads(permit._evidence_json), personal_task=permit, personal_execution=capability)
        head, _manifest = self._personal_scheduled_task(application, capability.task)
        view = current_daily_scope_source_view(consumers[1])
        if head != capability._scheduler_head or view is not capability._source_view:
            _personal_failure("PERSONAL_TASK_EXECUTION_SCOPE_CHANGED")
        policy, policy_digest = self._personal_selected_policy(application, capability.task, view)
        if policy is not capability._policy or policy_digest != capability.policy_digest:
            _personal_failure("PERSONAL_TASK_EXECUTION_POLICY_CHANGED")
        spec = view.spec if view is not None else application._spec
        if json.dumps(daily_source_static_binding(consumers[1], spec), sort_keys=True) != capability._source_binding_json:
            _personal_failure("PERSONAL_TASK_EXECUTION_SOURCE_CHANGED")
        for purpose, right in zip(("DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"), capability._rights):
            if _current_rights(consumers[1], spec, tuple(sorted(permit._task.instrument_ids)), purpose=purpose) is not right:
                _personal_failure("PERSONAL_TASK_EXECUTION_SOURCE_CHANGED")
        self._personal_execution_inputs(permit, resources)
        context, binding = permit._context, json.loads(permit._binding_json)
        if (context.record_store is not resources.research_team_record_store
                or application._runtime._team_record_store is not context.record_store
                or context.record_store.get_binding(capability.run_id) != binding):
            _personal_failure("PERSONAL_TASK_EXECUTION_JOURNAL_CHANGED")
        router = context.runner._role_router
        stores = [client.budget_store for _role, _request, _route, client in capability._route_clients]
        if _model_usage_writer_dependency(stores, profile=self._profile, required_routes=len(stores)).state != "VERIFIED":
            _personal_failure("PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED")
        for role_id, request_id, route_digest, client in capability._route_clients:
            if (router._clients.get(route_digest) is not client
                    or resources.research_team_runner_factory._route_clients.get(route_digest) is not client
                    or client.budget_store is not capability._usage_store):
                _personal_failure("PERSONAL_TASK_EXECUTION_MODEL_OWNER_CHANGED")
            role = next(row for row in binding["roles"] if row["role_id"] == role_id)
            route = next(row for row in (role["primary"], *role["fallbacks"]) if digest(row) == route_digest)
            code = router._check_personal_policy(route, client, role_id, request_id, "PREFLIGHT")
            if code is not None:
                _personal_failure(code)
        expected_grant = binding["usage_grant"]
        grant = capability._usage_store.grant(expected_grant["grant_id"])
        if (grant.kind is not BudgetKind.MODEL or grant.grant_id != expected_grant["grant_id"]
                or grant.grant_version != expected_grant["version"] or grant.account_id != expected_grant["account_id"]):
            _personal_failure("PERSONAL_TASK_EXECUTION_MODEL_GRANT_CHANGED")
        capability._usage_store.assert_active(expected_grant["grant_id"])
        self._personal_execution_book_current(capability)
        return capability

    def _assert_personal_task_current(self, permit):
        from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT

        if type(permit) is not _PersonalResearchTaskPermit or permit._lifecycle is not self:
            _personal_failure("PERSONAL_RESEARCH_TASK_PERMIT_REQUIRED")
        scope = permit._scope
        resources, application, lease = scope._resources_ref(), scope._application_ref(), scope._lease_ref()
        owner = self._assert_personal_research_owner(resources, application, lease)
        _automatic, version = self._personal_control(
            application, require_automatic=True, expected_permit=permit._automatic_permit,
            source_refresh_barrier=False,
        )
        if version != permit._ledger_version:
            _personal_failure("PERSONAL_RESEARCH_ACCOUNT_CHANGED")
        with self._lock:
            if (self._active_permit is not scope or scope._owner_ref() is not owner
                    or scope._permit_epoch != self._permit_epoch or scope._owner_generation != owner._generation
                    or scope._lease_nonce is not lease._close_lease_nonce
                    or not self._control_is_current(application, scope._control_gate_ref(), scope._control_epoch)):
                _personal_failure("PERSONAL_RESEARCH_TASK_REVOKED")
            if permit._binding_json is not None:
                self._assert_permit_locked(
                    scope, resources, application, lease, task=permit._task,
                    binding=json.loads(permit._binding_json), snapshot=scope._snapshot,
                    evidence=json.loads(permit._evidence_json), personal_task=permit,
                )
            else:
                application._runtime._verify_issued_snapshot(scope._snapshot)
                self._personal_task_clock_state(
                    owner, resources, json.loads(owner._configuration_json), scope,
                )
        permit._resolution.capability.revalidate_for_dispatch(
            payload=permit._resolution.as_dict(), required_uses=(LOCAL_MODEL_INPUT,),
        )
        if permit._context is not None:
            binding = json.loads(permit._binding_json)
            news = permit._context.runner.news_dispatch_capability
            if (permit._context.binding != binding or permit._context.runner._role_router._binding != binding
                    or permit._context.runner._role_router.news_dispatch_capability is not news):
                _personal_failure("PERSONAL_RESEARCH_PREPARED_BINDING_INVALID")
            news.revalidate_for_dispatch(binding_hash=binding["binding_hash"])

    @classmethod
    def _personal_task_clock_state(cls, owner, resources, configuration, scope):
        # Same-owner normal NTP sampling may advance calibration while five
        # roles run. Keep the original moving interval, rollback floor and
        # task expiry checks; no caller supplies a clock or replacement bounds.
        return cls._trusted_clock_state(
            owner, resources, configuration, expires_at=scope._expires_at,
            expected_owner=scope._clock_ref(), minimum_generation=scope._clock_generation,
            expected_binding_id=scope._clock_binding_id, expected_provider_id=scope._clock_provider_id,
            issued_lower=scope._clock_issued_lower, issued_upper=scope._clock_issued_upper,
        )

    def _validate_task_evidence(self, resources, runtime, snapshot, task, evidence, evidence_refs) -> None:
        """Revalidate the original task-bound inputs before permit issuance."""
        from datetime import date
        from zoneinfo import ZoneInfo
        from aq_next.data.snapshots import Snapshot, SnapshotStatus, SourceOrigin
        from aq_next.data.equity_disclosures import (
            REQUIRED_LOCAL_USES, EquityDisclosureProviderRegistry,
            _validate_runtime_news_evidence,
        )
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
        from aq_next.research.team_binding import MARKET_PAPER_EVIDENCE_KINDS, MARKET_PAPER_STRATEGY

        def reject(code: str) -> None:
            raise PaperRuntimeQualificationError(code)

        if (
            type(snapshot) is not Snapshot
            or snapshot.source.origin is not SourceOrigin.OBSERVED_FREE
            or (snapshot.status is not SnapshotStatus.READY and not snapshot.research_eligible)
            or type(evidence) is not dict or type(evidence.get("entries")) is not list
            or evidence.get("schema") != "AQN-RUNTIME-EVIDENCE/0.1"
            or type(evidence_refs) is not tuple
            or evidence.get("snapshot_hash") != snapshot.content_hash
            or evidence.get("snapshot_ref") != task.snapshot_id
            or task.snapshot_id != runtime._snapshot_ref(snapshot)
            or task.strategy_version != runtime._strategy_version
            or tuple(evidence_refs) != tuple(task.evidence_refs)
            or len(set(evidence_refs)) != len(evidence_refs)
        ):
            reject("PAPER_INFERENCE_PROBE_TASK_EVIDENCE_BINDING_INVALID")
        try:
            runtime._verify_issued_snapshot(snapshot)
            cutoff = self._as_instant(snapshot.knowledge_cutoff.isoformat())
            snapshot_at = self._as_instant(snapshot.snapshot_at.isoformat())
            as_of_date = snapshot.knowledge_cutoff.astimezone(ZoneInfo(snapshot.timezone)).date()
            task_at = self._as_instant(task.created_at)
            expires = self._as_instant(task.expires_at)
            reading = resources.ledger_clock.commit_reading()
            if (
                snapshot.knowledge_cutoff > snapshot.snapshot_at
                or snapshot_at > task_at
                or type(getattr(reading, "upper", None)) is not datetime
                or reading.upper.tzinfo is None
                or reading.upper.astimezone(timezone.utc) >= expires
            ):
                reject("PAPER_INFERENCE_PROBE_TASK_TIME_INVALID")
        except PaperRuntimeQualificationError:
            raise
        except Exception:
            reject("PAPER_INFERENCE_PROBE_TASK_TIME_INVALID")

        entries_by_kind: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
        refs = []
        for entry in evidence["entries"]:
            if type(entry) is not dict or type(entry.get("kind")) is not str:
                reject("PAPER_INFERENCE_PROBE_TASK_EVIDENCE_INVALID")
            instrument_id = entry.get("instrument_id")
            reference = entry.get("evidence_ref")
            if type(instrument_id) is not str or type(reference) is not str:
                reject("PAPER_INFERENCE_PROBE_TASK_EVIDENCE_INVALID")
            refs.append(reference)
            entries_by_kind.setdefault((entry["kind"], instrument_id), []).append(entry)
        if tuple(refs) != tuple(evidence_refs):
            reject("PAPER_INFERENCE_PROBE_TASK_EVIDENCE_INVALID")

        for instrument_id in task.instrument_ids:
            instruments = entries_by_kind.get(("INSTRUMENT", instrument_id), ())
            if len(instruments) != 1 or type(instruments[0].get("value")) is not dict:
                reject("PAPER_INFERENCE_PROBE_PIT_EVIDENCE_INVALID")
            market_rows = []
            market_dates: set[date] = set()
            for kind in ("RAW_PRICE", "RESEARCH_PRICE"):
                rows = entries_by_kind.get((kind, instrument_id), ())
                if len(rows) != 1 or type(rows[0].get("value")) is not dict:
                    reject("PAPER_INFERENCE_PROBE_PIT_EVIDENCE_INVALID")
                value_rows = rows[0]["value"].get("rows")
                if type(value_rows) is not list:
                    reject("PAPER_INFERENCE_PROBE_PIT_EVIDENCE_INVALID")
                market_rows.extend(value_rows)
            if not market_rows:
                reject("PAPER_INFERENCE_PROBE_PIT_COVERAGE_NOT_READY")
            try:
                for row in market_rows:
                    if type(row) is not dict or type(row.get("trade_date")) is not str:
                        reject("PAPER_INFERENCE_PROBE_PIT_EVIDENCE_INVALID")
                    trade_date = date.fromisoformat(row["trade_date"])
                    available_at = self._as_instant(row.get("available_at"))
                    if available_at > cutoff or trade_date > as_of_date:
                        reject("PAPER_INFERENCE_PROBE_PIT_AS_OF_INVALID")
                    market_dates.add(trade_date)
            except PaperRuntimeQualificationError:
                raise
            except Exception:
                reject("PAPER_INFERENCE_PROBE_PIT_EVIDENCE_INVALID")
            calendars = entries_by_kind.get(("CALENDAR", instrument_id), ())
            if len(calendars) != 1 or type(calendars[0].get("value")) is not dict:
                reject("PAPER_INFERENCE_PROBE_PIT_CALENDAR_NOT_READY")
            calendar_rows = calendars[0]["value"].get("rows")
            if type(calendar_rows) is not list:
                reject("PAPER_INFERENCE_PROBE_PIT_CALENDAR_NOT_READY")
            calendar_dates = set()
            try:
                for row in calendar_rows:
                    if type(row) is not dict or type(row.get("trade_date")) is not str:
                        reject("PAPER_INFERENCE_PROBE_PIT_CALENDAR_INVALID")
                    available_at = self._as_instant(row.get("available_at"))
                    trade_date = date.fromisoformat(row["trade_date"])
                    if available_at > cutoff or trade_date > as_of_date:
                        reject("PAPER_INFERENCE_PROBE_PIT_CALENDAR_AS_OF_INVALID")
                    calendar_dates.add(trade_date)
            except PaperRuntimeQualificationError:
                raise
            except Exception:
                reject("PAPER_INFERENCE_PROBE_PIT_CALENDAR_INVALID")
            if not market_dates.issubset(calendar_dates):
                reject("PAPER_INFERENCE_PROBE_PIT_CALENDAR_COVERAGE_NOT_READY")

        if task.strategy_version == MARKET_PAPER_STRATEGY:
            if any(kind not in MARKET_PAPER_EVIDENCE_KINDS for kind, _ in entries_by_kind):
                reject("PAPER_INFERENCE_PROBE_TASK_EVIDENCE_INVALID")
            return

        factory = resources.research_team_runner_factory
        registry = getattr(factory, "disclosure_registry", None)
        if type(registry) is not EquityDisclosureProviderRegistry:
            reject("PAPER_CONFIG6_NEWS_SOURCE_NOT_READY")
        news_by_instrument: dict[str, Mapping[str, Any]] = {}
        for entry in evidence["entries"]:
            if entry.get("kind") != "NEWS_ANNOUNCEMENT":
                continue
            instrument_id = entry.get("instrument_id")
            if type(instrument_id) is not str or instrument_id in news_by_instrument:
                reject("PAPER_INFERENCE_PROBE_NEWS_EVIDENCE_INVALID")
            news_by_instrument[instrument_id] = entry
        if set(news_by_instrument) != set(task.instrument_ids):
            reject("PAPER_INFERENCE_PROBE_NEWS_COVERAGE_NOT_READY")
        try:
            effective_uses = factory._effective_disclosure_uses(REQUIRED_LOCAL_USES)
            resolutions = _validate_runtime_news_evidence(
                registry, evidence, snapshot_hash=snapshot.content_hash,
                knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(),
                instrument_ids=task.instrument_ids, required_uses=effective_uses,
            )
            # A complete-model qualification still needs full coverage. The
            # v2 wrapper carries explicit missing states for ordinary limited
            # research; admitting its shape must never promote those states.
            if any(resolution.status not in {"PRESENT", "NO_EVENT"} or resolution.coverage is None
                   for _instrument, resolution in resolutions):
                reject("PAPER_INFERENCE_PROBE_NEWS_COVERAGE_NOT_READY")
        except PaperRuntimeQualificationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            reject(code if type(code) is str else "PAPER_INFERENCE_PROBE_NEWS_EVIDENCE_INVALID")

    def dependency(self, *, resources, profile_lease, execution_policy):
        from aq_next.paper_runtime_qualification import _missing, _verified
        try:
            receipt = self._receipt_for_current_scope()
        except Exception:
            receipt = None
        if receipt is None:
            return _missing("model.inference", "PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED")
        application = self._application_ref() if self._application_ref is not None else None
        failure_codes: list[str] = []
        if application is None or not self._receipt_current(
            receipt, resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
            failure_codes=failure_codes,
        ):
            transient_clock_code = (
                {
                    "PAPER_TRUSTED_CLOCK_REALIGNING": "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REALIGNING",
                    "PAPER_TRUSTED_CLOCK_REFRESHING": "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REFRESHING",
                }.get(failure_codes[0]) if len(failure_codes) == 1 else None
            )
            return _missing(
                "model.inference",
                transient_clock_code or "PAPER_CONFIG6_ROLE_INFERENCE_RECEIPT_INVALID",
            )
        evidence = {
            "task_id": receipt.task_id, "run_id": receipt.run_id,
            "binding_hash": receipt.binding_hash,
            "configuration_digest": receipt.configuration_digest,
            "policy_digest": receipt.policy_digest,
            "role_ids": list(receipt.attempted_role_ids),
            "route_digests": list(receipt.route_digests),
        }
        if receipt.daily_scope_binding_json is not None:
            evidence.update({
                "daily_scope_binding_json": receipt.daily_scope_binding_json,
                "daily_scope_task_key": receipt.daily_scope_task_key,
                "qualified_scope_digest": receipt.qualified_scope_digest,
            })
        return _verified("model.inference", evidence)

    def qualify(self, *, resources, application, profile_lease, execution_policy, command_key: str):
        owner = self._owner_ref()
        from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner, PaperRuntimeQualificationError
        from aq_next.persistence.profile_lease import ProfileLease

        bound_application = self._application_ref() if self._application_ref is not None else None
        if (
            type(owner) is not _RuntimeQualificationOwner
            or resources is not self._resources_ref()
            or bound_application is not application
        ):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH")
        if (
            type(profile_lease) is not ProfileLease
            or profile_lease.profile_root.resolve(strict=True) != self._profile
        ):
            raise PaperRuntimeQualificationError("PAPER_RUNTIME_QUALIFICATION_LEASE_MISMATCH")
        profile_lease.assert_owner()
        if type(command_key) is not str or not command_key:
            raise PaperRuntimeQualificationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY, model_roles_for_strategy

        configuration = json.loads(owner._configuration_json)
        task_id = self._task_id(self._profile, configuration["digest"], command_key)
        strategy_version = configuration["strategy_version"]
        role_ids = model_roles_for_strategy(strategy_version)
        requires_news = strategy_version != MARKET_PAPER_STRATEGY
        if getattr(application._runtime, "_strategy_version", None) != strategy_version:
            return InferenceQualificationProbeReport(
                "NOT_READY", task_id, None, ("PAPER_INFERENCE_QUALIFICATION_TASK_INVALID",),
            )
        store = resources.research_team_record_store

        # Read the original immutable receipt before checking source resolvers,
        # creating a task, or calling Runtime._prepare_team_v2_context.
        found, old_run_id, old_roles, scan_complete = self._existing_attempt(store, task_id)
        if found:
            try:
                receipt = self._receipt_for_current_scope()
            except Exception:
                receipt = None
            if receipt is not None and receipt.task_id == task_id and self._receipt_current(
                receipt, resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                require_original_control_epoch=True,
            ):
                return InferenceQualificationProbeReport(
                    "QUALIFIED", task_id, receipt.run_id, (), receipt.attempted_role_ids,
                )
            return InferenceQualificationProbeReport(
                "UNKNOWN" if old_roles or not scan_complete else "INCOMPLETE", task_id, old_run_id,
                (
                    "PAPER_INFERENCE_QUALIFICATION_PRIOR_ATTEMPT_UNVERIFIABLE"
                    if not scan_complete else "PAPER_INFERENCE_QUALIFICATION_PRIOR_ATTEMPT_INCOMPLETE",
                ), old_roles,
            )

        blockers = self._preflight(
            resources, application, profile_lease, execution_policy, issue_rights=True,
        )
        if blockers:
            return InferenceQualificationProbeReport("NOT_READY", task_id, None, blockers)

        from aq_next.data.snapshots import Snapshot
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
        from aq_next.paper_runtime_resources import (
            ModelQualificationProbeScope, PaperRuntimeResources,
        )
        from aq_next.research.team_records import TeamRecordStore

        runtime = application._runtime
        resolver = resources.snapshot_resolver
        resolver_owner = getattr(resolver, "__self__", None)
        if (
            not callable(resolver)
            or type(resolver_owner) is not ObservedPaperMarketData
            or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
            or ObservedPaperMarketData.is_bound_to_runtime(
                resolver_owner, runtime,
            ) is not True
        ):
            return InferenceQualificationProbeReport(
                "NOT_READY", task_id, None,
                ("PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY",),
            )

        permit = None
        router = None
        original_news_check = None
        attempted_roles: tuple[str, ...] = ()
        run_id = None
        daily_scope_key = None
        probe_scope = None
        try:
            with profile_lease.operation():
                profile_lease.assert_owner()
                if getattr(runtime, "_closed", False) or getattr(application, "_closed", False):
                    raise PaperRuntimeQualificationError("PAPER_APPLICATION_CLOSED")
                blockers = self._preflight(
                    resources, application, profile_lease, execution_policy,
                )
                if blockers:
                    raise PaperRuntimeQualificationError(blockers[0])
                if (
                    resources.snapshot_resolver is not owner._resource_bindings["snapshot_resolver"]
                    or type(getattr(resources.snapshot_resolver, "__self__", None)) is not ObservedPaperMarketData
                    or getattr(resources.snapshot_resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
            or ObservedPaperMarketData.is_bound_to_runtime(
                resolver_owner, runtime,
            ) is not True
                ):
                    raise PaperRuntimeQualificationError("PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY")
                try:
                    probe_scope, _source_policy = self._model_probe_scope(
                        resources,
                        application=application, profile_lease=profile_lease,
                        execution_policy=execution_policy,
                    )
                    daily_scope_key = self._daily_scope_key()
                except Exception as exc:
                    raise PaperRuntimeQualificationError(
                        getattr(exc, "code", None)
                        if type(getattr(exc, "code", None)) is str
                        else "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED"
                    ) from None
                if (
                    type(probe_scope) is not ModelQualificationProbeScope
                    or not probe_scope.symbols
                    or probe_scope.probe_symbol not in probe_scope.symbols
                ):
                    raise PaperRuntimeQualificationError("PAPER_CONFIG6_SYMBOL_SCOPE_NOT_READY")
                symbols = (probe_scope.probe_symbol,)
                probe_control_gate, probe_control_epoch = self._control_state(application)
                now_reading = resources.ledger_clock.commit_reading()
                expires_at = now_reading.upper + timedelta(minutes=15)

                class _ResolverRequest:
                    __slots__ = ("task_key",)

                    def __init__(self, value):
                        self.task_key = value

                resolver_request = _ResolverRequest(task_id)
                snapshot_symbols = symbols
                if not requires_news:
                    # Value the probe symbol against the whole current Paper
                    # book using its original authorized snapshot. Only the
                    # probe symbol is projected into the model evidence.
                    from aq_next.daily_scope_order import _instrument_symbol
                    from aq_next.data.paper_daily_source_consumer import _held_valuation_instruments

                    held = _held_valuation_instruments(runtime._ledger.snapshot())
                    held_symbols = tuple(map(_instrument_symbol, held))
                    if not set(held_symbols).issubset(probe_scope.symbols):
                        raise PaperRuntimeQualificationError("PAPER_DAILY_SOURCE_SCOPE_INVALID")
                    if held_symbols:
                        # Prefer the default when it is already held. Otherwise
                        # use the first held symbol in canonical ledger order.
                        if probe_scope.probe_symbol not in held_symbols:
                            symbols = (held_symbols[0],)
                        snapshot_symbols = held_symbols
                snapshot = resolver(resolver_request, symbols=snapshot_symbols)
                if type(snapshot) is not Snapshot:
                    raise PaperRuntimeQualificationError("PAPER_INFERENCE_PROBE_SNAPSHOT_INVALID")
                runtime._verify_issued_snapshot(snapshot)
                blockers = self._preflight(
                    resources, application, profile_lease, execution_policy,
                )
                if blockers:
                    raise PaperRuntimeQualificationError(blockers[0])
                task, evidence, evidence_refs = runtime.prepare_qualification_probe_inputs(
                    snapshot, task_id=task_id, symbols=symbols, expires_at=expires_at,
                    include_formal_news=requires_news,
                )
                blockers = self._preflight(
                    resources, application, profile_lease, execution_policy,
                )
                if blockers:
                    raise PaperRuntimeQualificationError(blockers[0])
                self._validate_task_evidence(
                    resources, runtime, snapshot, task, evidence, evidence_refs,
                )
                blockers = self._preflight(
                    resources, application, profile_lease, execution_policy,
                )
                if blockers:
                    raise PaperRuntimeQualificationError(blockers[0])

                # The owner issues the one-use permit after the actual snapshot,
                # PIT, NEWS, clock, routes, grants, capacity, and phase inputs
                # have all been revalidated, but before TeamFactory.prepare
                # creates any durable task binding.
                permit = self._issue_permit(
                    owner=owner, resources=resources, application=application,
                    profile_lease=profile_lease, task=task, snapshot=snapshot,
                    evidence=evidence, control_gate=probe_control_gate,
                    control_epoch=probe_control_epoch,
                )
                run_id = permit._run_id
                context, binding, _runtime_identity, team_now, completion_clock, readings = (
                    runtime._prepare_team_v2_context(task, evidence, evidence_refs)
                )
                run_id = binding["run_id"]
                if type(context.record_store) is not TeamRecordStore:
                    raise PaperRuntimeQualificationError("PAPER_INFERENCE_PROBE_TEAM_STORE_INVALID")
                from aq_next.data.equity_disclosures import QualifiedNewsDispatchCapability
                news_capability = context.runner.news_dispatch_capability
                if requires_news and type(news_capability) is not QualifiedNewsDispatchCapability:
                    raise PaperRuntimeQualificationError("PAPER_CONFIG6_NEWS_SOURCE_NOT_READY")
                if not requires_news and news_capability is not None:
                    raise PaperRuntimeQualificationError("PAPER_INFERENCE_PROBE_TASK_EVIDENCE_INVALID")
                self._bind_prepared_context(
                    permit, context=context, task=task, binding=binding,
                    snapshot=snapshot, evidence=evidence,
                )
                router = context.runner._role_router
                original_news_check = router._check_news_dispatch

                def guarded_news_check():
                    self._assert_permit(
                        permit, resources=resources, application=application,
                        profile_lease=profile_lease, execution_policy=execution_policy,
                        task=task, binding=binding, snapshot=snapshot, evidence=evidence,
                    )
                    return original_news_check()

                router._check_news_dispatch = guarded_news_check

                def guarded_completion_clock():
                    self._assert_permit(
                        permit, resources=resources, application=application,
                        profile_lease=profile_lease, execution_policy=execution_policy,
                        task=task, binding=binding, snapshot=snapshot, evidence=evidence,
                    )
                    return completion_clock()

                self._assert_permit(
                    permit, resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    task=task, binding=binding, snapshot=snapshot, evidence=evidence,
                )
                result = context.runner.run(
                    task=task, evidence=json.loads(json.dumps(evidence)), evidence_refs=tuple(evidence_refs),
                    complete=lambda *_args, **_kwargs: (_ for _ in ()).throw(
                        PaperRuntimeQualificationError("TEAM_V2_ROUTER_REQUIRED")
                    ),
                    now=team_now, completion_clock=guarded_completion_clock,
                    local_projection=runtime._team_v2_reference_projection,
                    knowledge_context=(), team_binding=binding,
                )
                attempted_roles = self._read_attempted_roles(context.record_store, task.task_id, run_id)
                self._assert_permit(
                    permit, resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    task=task, binding=binding, snapshot=snapshot, evidence=evidence,
                )
                final_id = "model-qualification-" + task_id
                context.runner.finalize_run(result.run_record, final_id)
                selected_routes = self._read_success_route_digests(
                    context.record_store, task.task_id, run_id,
                )
                from aq_next.providers.budgeted import BudgetedModelClient
                # These are the exact clients held by the frozen router that
                # performed this attempt, before comparing them with the
                # factory's currently issued route table during revalidation.
                route_clients = context.runner._role_router._clients
                selected_clients = [route_clients.get(route_digest) for route_digest in selected_routes]
                usage_stores = {
                    id(client.budget_store): client.budget_store
                    for client in selected_clients if type(client) is BudgetedModelClient
                }
                if (
                    len(selected_clients) != len(selected_routes)
                    or not selected_clients
                    or any(type(client) is not BudgetedModelClient for client in selected_clients)
                    or len(usage_stores) != 1
                ):
                    raise PaperRuntimeQualificationError("PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED")
                usage_store = next(iter(usage_stores.values()))
                if not self._validate_run_receipt(
                    store=context.record_store, task=task, binding=binding, final_id=final_id,
                    usage_store=usage_store,
                    usage_grant_id=configuration["model_grant_id"],
                    profile_lease=profile_lease,
                ):
                    raise PaperRuntimeQualificationError("PAPER_INFERENCE_PROBE_RECEIPT_INVALID")
                self._assert_permit(
                    permit, resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    task=task, binding=binding, snapshot=snapshot, evidence=evidence,
                )
                scope_publication_generation = None
                if daily_scope_key is not None:
                    # A task receipt may inherit only the generation of the
                    # already-published original runtime owner. It remains in
                    # a separate task-keyed map and never publishes a new
                    # runtime capability or adopts Root source rights.
                    with owner._lock:
                        if (
                            owner._published is getattr(
                                application, "_runtime_qualified_capability", None,
                            )
                            and owner._generation == permit._owner_generation
                            and not owner._revoked and not owner._retired
                        ):
                            scope_publication_generation = owner._generation
                receipt = _InferenceQualificationReceipt(
                    task_id=task.task_id, run_id=run_id, binding_hash=binding["binding_hash"],
                    configuration_digest=configuration["digest"],
                    policy_digest=configuration["policy_digest"],
                    profile_id=permit._profile_id,
                    account_id=configuration["account_id"],
                    lease_nonce=profile_lease._close_lease_nonce,
                    permit_generation=permit._owner_generation,
                    publication_generation=scope_publication_generation,
                    control_gate=permit._control_gate_ref(),
                    control_epoch=permit._control_epoch,
                    clock_owner=permit._clock_ref(),
                    clock_generation=permit._clock_generation,
                    clock_binding_id=permit._clock_binding_id,
                    clock_provider_id=permit._clock_provider_id,
                    clock_issued_lower=permit._clock_issued_lower,
                    clock_issued_upper=permit._clock_issued_upper,
                    probe_expires_at=task.expires_at,
                    attempted_role_ids=role_ids,
                    route_digests=self._read_success_route_digests(
                        context.record_store, task.task_id, run_id,
                    ),
                    route_clients=tuple((route_digest, route_clients[route_digest]) for route_digest in selected_routes),
                    usage_store=usage_store,
                    pit_source_rights=self._source_bucket().get("pit"),
                    news_source_rights=self._source_bucket().get("news"),
                    daily_source_rights=self._source_bucket().get("daily"),
                    task=task, binding=json.loads(json.dumps(binding)),
                    evidence=json.loads(json.dumps(evidence)),
                    news_capability=context.runner.news_dispatch_capability,
                    snapshot=snapshot,
                    daily_scope_binding_json=(daily_scope_key[0]
                                              if daily_scope_key is not None else None),
                    daily_scope_task_key=(daily_scope_key[1]
                                          if daily_scope_key is not None else None),
                    qualified_scope_digest=(
                        probe_scope.qualified_scope_digest
                        if daily_scope_key is not None and probe_scope is not None else None
                    ),
                )
                with self._lock:
                    self._assert_permit_locked(
                        permit, resources, application, profile_lease,
                        task=task, binding=binding, snapshot=snapshot, evidence=evidence,
                    )
                    self._save_receipt_for_current_scope(receipt)
                    self._active_permit = None
                    self._active_binding_hash = None
                return InferenceQualificationProbeReport(
                    "QUALIFIED", task_id, run_id, (), role_ids,
                )
        except Exception as exc:
            found_after, old_run_id, old_roles, scan_complete = self._existing_attempt(store, task_id)
            if run_id is None:
                run_id = old_run_id
            attempted_roles = tuple(sorted(set(old_roles) | set(
                self._read_attempted_roles(store, task_id, run_id) if run_id else ()
            )))
            with self._lock:
                if permit is not None and self._active_permit is permit:
                    self._active_permit = None
                    self._active_binding_hash = None
            code = getattr(exc, "code", None)
            if found_after:
                prior_attempt_code = (
                    "PAPER_INFERENCE_QUALIFICATION_PRIOR_ATTEMPT_UNVERIFIABLE"
                    if not scan_complete else "PAPER_INFERENCE_QUALIFICATION_PRIOR_ATTEMPT_INCOMPLETE"
                )
                reason_codes = (prior_attempt_code,)
                # Only a structured error code belongs alongside the durable
                # attempt marker. Provider exception messages are not public.
                if (type(code) is str and code != prior_attempt_code
                        and re.fullmatch(r"[A-Z][A-Z0-9_]{0,159}", code)):
                    reason_codes = (code, prior_attempt_code)
                return InferenceQualificationProbeReport(
                    "UNKNOWN" if attempted_roles or not scan_complete else "INCOMPLETE",
                    task_id, run_id, reason_codes, attempted_roles,
                )
            if code is None and isinstance(exc, ValueError) and exc.args:
                code = exc.args[0]
            if type(code) is not str or not code.isascii() or not code.replace("_", "").isalnum():
                code = "PAPER_INFERENCE_QUALIFICATION_NOT_READY"
            return InferenceQualificationProbeReport("NOT_READY", task_id, None, (code,))
        finally:
            if router is not None and original_news_check is not None:
                router._check_news_dispatch = original_news_check

    def _issue_permit(
        self, *, owner, resources, application, profile_lease, task, snapshot, evidence,
        control_gate, control_epoch,
    ):
        from aq_next.contracts import digest
        from aq_next.research.team_binding import model_roles_for_strategy
        from aq_next.research.team_runtime import expected_team_run_id

        configuration = json.loads(owner._configuration_json)
        role_ids = model_roles_for_strategy(task.strategy_version)
        route_digests = tuple(sorted({
            digest(route)
            for role in configuration["team_role_routes"] if role["role_id"] in role_ids
            for route in (role["primary"], *role["fallbacks"])
        }))
        if (
            task.task_id == "" or task.decision_schema_version != 2
            or task.expires_at == "" or task.snapshot_id != application._runtime._snapshot_ref(snapshot)
            or not route_digests
        ):
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_TASK_INVALID")
        profile_id = _trusted_profile_id(
            application, profile_lease,
            expected_configuration_digest=configuration["digest"],
        )
        if not self._control_is_current(application, control_gate, control_epoch):
            raise ValueError("PAPER_OPERATOR_INTERVENTION_PENDING")
        clock_owner, clock_source, clock_generation, clock_reading = (
            self._trusted_clock_state(
                owner, resources, configuration, expires_at=task.expires_at,
            )
        )
        clock_binding_id = clock_source.binding_id
        clock_provider_id = clock_source.provider_id
        run_id = expected_team_run_id(task)
        with owner._lock:
            with self._lock:
                if self._active_permit is not None:
                    raise ValueError("PAPER_INFERENCE_QUALIFICATION_ALREADY_ACTIVE")
                if owner._retired or owner._revoked:
                    raise ValueError("PAPER_RUNTIME_QUALIFICATION_REVOKED")
                self._permit_epoch += 1
                permit = _QualificationProbePermit(
                    owner=owner, resources=resources, application=application,
                    profile_lease=profile_lease, owner_generation=owner._generation,
                    permit_epoch=self._permit_epoch,
                    task_id=task.task_id, run_id=run_id,
                    configuration_digest=configuration["digest"],
                    policy_digest=configuration["policy_digest"],
                    profile_id=profile_id, account_id=configuration["account_id"],
                    snapshot_hash=snapshot.content_hash,
                    evidence_digest=digest(evidence), route_digests=route_digests,
                    snapshot=snapshot, expires_at=task.expires_at,
                    control_gate=control_gate, control_epoch=control_epoch,
                    clock_owner=clock_owner, clock_generation=clock_generation,
                    clock_binding_id=clock_binding_id, clock_provider_id=clock_provider_id,
                    clock_reading=clock_reading, _token=_PROBE_TOKEN,
                )
                self._active_permit = permit
                return permit

    @staticmethod
    def _control_state(application):
        from aq_next.paper_application import _AutomaticPermitGate

        gate = getattr(application, "_intervention_gate", None)
        if type(gate) is not _AutomaticPermitGate:
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_CONTROL_GATE_INVALID")
        epoch = gate.observation_epoch()
        if type(epoch) is not int or epoch < 0:
            raise ValueError("PAPER_OPERATOR_INTERVENTION_PENDING")
        return gate, epoch

    @classmethod
    def _control_is_current(cls, application, gate, epoch) -> bool:
        from aq_next.paper_application import _AutomaticPermitGate

        return bool(
            type(gate) is _AutomaticPermitGate
            and getattr(application, "_intervention_gate", None) is gate
            and type(epoch) is int
            and gate.observation_is_current(epoch)
        )

    @staticmethod
    def _trusted_clock_state(
        owner, resources, configuration, *, expires_at: str | None,
        expected_owner=None, minimum_generation: int | None = None,
        expected_binding_id: str | None = None, expected_provider_id: str | None = None,
        issued_lower: datetime | None = None, issued_upper: datetime | None = None,
    ):
        from aq_next.paper_runtime_resources import WindowsNtpClock, _resolve_clock_source

        clock = getattr(resources, "ledger_clock", None)
        if (
            type(clock) is not WindowsNtpClock
            or clock is not owner._resource_bindings.get("ledger_clock")
            or (expected_owner is not None and clock is not expected_owner)
        ):
            raise ValueError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY")
        source = _resolve_clock_source(configuration.get("clock_binding_id"))
        generation_before = getattr(clock, "calibration_generation", None)
        if (
            type(generation_before) is not int or generation_before < 1
            or clock._source != source
            or clock.provider_id != source.provider_id
            or (minimum_generation is not None and generation_before < minimum_generation)
            or (expected_binding_id is not None and source.binding_id != expected_binding_id)
            or (expected_provider_id is not None and source.provider_id != expected_provider_id)
        ):
            raise ValueError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_CHANGED")
        reading = clock.commit_reading()
        generation_after = getattr(clock, "calibration_generation", None)
        if (
            type(generation_after) is not int or generation_after != generation_before
            or type(getattr(reading, "lower", None)) is not datetime
            or type(getattr(reading, "upper", None)) is not datetime
            or reading.lower.tzinfo is None or reading.lower.utcoffset() is None
            or reading.upper.tzinfo is None or reading.upper.utcoffset() is None
            or reading.lower > reading.upper
            or reading.origin != source.provider_id
        ):
            raise ValueError("PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_INVALID")
        lower = reading.lower.astimezone(timezone.utc)
        upper = reading.upper.astimezone(timezone.utc)
        with owner._lock:
            floor = owner._clock_floor
            if (
                floor is not None
                and (lower < floor[0].astimezone(timezone.utc) or upper < floor[1].astimezone(timezone.utc))
            ):
                raise ValueError("PAPER_INFERENCE_QUALIFICATION_TRUSTED_CLOCK_ROLLBACK")
            if (
                issued_lower is not None and lower < issued_lower.astimezone(timezone.utc)
                or issued_upper is not None and upper < issued_upper.astimezone(timezone.utc)
            ):
                raise ValueError("PAPER_INFERENCE_QUALIFICATION_TRUSTED_CLOCK_ROLLBACK")
            if expires_at is not None and upper >= _InferenceQualificationLifecycle._as_instant(expires_at):
                raise ValueError("PAPER_INFERENCE_QUALIFICATION_TRUSTED_CLOCK_EXPIRED")
            owner._clock_floor = (reading.lower, reading.upper)
        return clock, source, generation_before, reading

    @staticmethod
    def _personal_binding_configuration_current(permit, binding, *, personal):
        from aq_next.research.team_binding import BINDING_SCHEMA_ID_V3, _PRESET_ACTIVATION_FIELDS
        from aq_next.runtime import _validate_preset_activation_binding

        if not personal or binding.get("schema_id") != BINDING_SCHEMA_ID_V3:
            return binding.get("preset_digest") == permit._configuration_digest
        application = permit._application_ref()
        scheduler = application._scheduler
        record = scheduler._read_verified()["tasks"].get(permit._task_id)
        if type(record) is not dict or record.get("status") != "RUNNING":
            return False
        activation = _validate_preset_activation_binding(record.get("preset_activation_binding"), task_key=permit._task_id)
        scheduler.assert_preset_activation_current(activation)
        return (
            binding.get("scheduler_task_key") == permit._task_id
            and all(binding.get(name) == activation.get(name) for name in _PRESET_ACTIVATION_FIELDS
                    if name != "scheduler_task_key")
            and binding.get("preset_id") == activation["preset_ref"]["preset_id"]
            and binding.get("preset_version") == str(activation["preset_ref"]["version"])
            and binding.get("preset_digest") == activation["preset_digest"]
        )

    def _bind_prepared_context(self, permit, *, context, task, binding, snapshot, evidence, personal_task=None):
        from aq_next.contracts import digest
        from aq_next.research.team_binding import validate_team_binding
        from aq_next.research.team_runtime import expected_team_run_id
        from aq_next.research.team_records import TeamRecordStore

        route_digests = tuple(sorted({
            digest(route)
            for role in binding.get("roles", ())
            for route in (role["primary"], *role["fallbacks"])
        }))
        resources = self._resources_ref()
        owner = self._owner_ref()
        if resources is None or owner is None:
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_OWNER_MISMATCH")
        configuration = json.loads(owner._configuration_json)
        if (
            type(context.record_store) is not TeamRecordStore
            or context.record_store is not resources.research_team_record_store
            or binding.get("run_id") != expected_team_run_id(task)
            or binding.get("run_id") != permit._run_id
            or binding.get("task_id") != permit._task_id
            or binding.get("strategy_version") != task.strategy_version
            or not self._personal_binding_configuration_current(permit, binding, personal=personal_task is not None)
            or binding.get("usage_grant") != {
                "grant_id": configuration["model_grant_id"],
                "version": configuration["model_grant_version"],
                "account_id": configuration["model_account_id"],
            }
            or binding.get("snapshot_hash") != permit._snapshot_hash
            or binding.get("evidence_digest") != permit._evidence_digest
            or snapshot is not permit._snapshot
            or digest(evidence) != permit._evidence_digest
            or route_digests != permit._route_digests
            or validate_team_binding(binding).get("binding_hash") != binding.get("binding_hash")
            or context.record_store.get_binding(binding["run_id"]) != binding
        ):
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_PREPARED_BINDING_INVALID")
        with self._lock:
            if self._active_permit is not permit or self._active_binding_hash is not None:
                raise ValueError("PAPER_INFERENCE_QUALIFICATION_PERMIT_REVOKED")
            self._active_binding_hash = binding["binding_hash"]

    def _assert_permit_locked(
        self, permit, resources, application, profile_lease, *, task, binding, snapshot, evidence,
        personal_task=None, personal_execution=None,
    ):
        from aq_next.contracts import digest
        from aq_next.paper_profile import policy_binding_digest
        from aq_next.research.team_binding import validate_team_binding

        owner = self._owner_ref()
        if personal_task is not None and (
            type(personal_task) is not _PersonalResearchTaskPermit
            or personal_task._scope is not permit or personal_task._lifecycle is not self
        ):
            _personal_failure("PERSONAL_RESEARCH_TASK_PERMIT_REQUIRED")
        if personal_execution is None:
            active = (self._active_permit is permit and self._active_binding_hash is not None
                      and permit._permit_epoch == self._permit_epoch)
            binding_hash = self._active_binding_hash
        else:
            active = (type(personal_execution) is _PersonalTaskExecutionCapability
                      and getattr(self._personal_execution, "current", None) is personal_execution
                      and personal_execution._permit is personal_task
                      and personal_execution._epoch == self._permit_epoch)
            binding_hash = personal_execution._proof.result.team_binding_hash if active else None
        configuration = json.loads(owner._configuration_json) if owner is not None else {}
        spec = getattr(application, "_spec", None)
        try:
            trusted_profile_id = _trusted_profile_id(
                application, profile_lease,
                expected_configuration_digest=configuration.get("digest"),
            )
        except Exception:
            trusted_profile_id = None
        manifest = None
        try:
            manifest = spec.policy.manifest()
        except Exception:
            pass
        if (
            type(permit) is not _QualificationProbePermit
            or not active
            or owner is None or permit._owner_ref() is not owner
            or permit._resources_ref() is not resources
            or permit._application_ref() is not application
            or permit._lease_ref() is not profile_lease
            or permit._lease_nonce is not getattr(profile_lease, "_close_lease_nonce", None)
            or permit._owner_generation != owner._generation
            or owner._revoked or owner._retired
            or getattr(application, "_closed", False) or getattr(application, "_closing", False)
            or getattr(getattr(application, "_runtime", None), "_closed", False)
            or permit._configuration_digest != configuration.get("digest")
            or permit._policy_digest != configuration.get("policy_digest")
            or permit._profile_id != trusted_profile_id
            or permit._account_id != configuration.get("account_id")
            or not self._control_is_current(
                application, permit._control_gate_ref(), permit._control_epoch,
            )
            or getattr(spec, "account_configuration_schema", None) != configuration.get("schema")
            or getattr(spec, "account_configuration_digest", None) != permit._configuration_digest
            or getattr(spec, "account_id", None) != permit._account_id
            or manifest is None
            or policy_binding_digest(manifest) != permit._policy_digest
            or getattr(resources, "_runtime_qualification_owner", None) is not owner
            or profile_lease.profile_root.resolve(strict=True) != self._profile
            or task.task_id != permit._task_id
            or task.expires_at != permit._expires_at
            or binding.get("run_id") != permit._run_id
            or binding.get("task_id") != permit._task_id
            or binding.get("binding_hash") != binding_hash
            or binding.get("strategy_version") != task.strategy_version
            or validate_team_binding(binding).get("binding_hash") != binding_hash
            or not self._personal_binding_configuration_current(permit, binding, personal=personal_task is not None)
            or binding.get("snapshot_hash") != permit._snapshot_hash
            or binding.get("evidence_digest") != permit._evidence_digest
            or tuple(sorted({
                digest(route)
                for role in binding["roles"]
                for route in (role["primary"], *role["fallbacks"])
            })) != permit._route_digests
            or snapshot is not permit._snapshot
            or snapshot.content_hash != permit._snapshot_hash
            or digest(evidence) != permit._evidence_digest
        ):
            raise ValueError("PAPER_INFERENCE_QUALIFICATION_PERMIT_REVOKED")
        profile_lease.assert_owner()
        resources = permit._resources_ref()
        runtime = getattr(application, "_runtime", None)
        runtime._verify_issued_snapshot(snapshot)
        if personal_execution is not None:
            clock, source, generation, reading = self._trusted_clock_state(
                owner, resources, configuration, expires_at=permit._expires_at,
                expected_owner=permit._clock_ref(), minimum_generation=self._personal_execution.clock_generation,
                expected_binding_id=permit._clock_binding_id, expected_provider_id=permit._clock_provider_id,
                issued_lower=permit._clock_issued_lower, issued_upper=permit._clock_issued_upper,
            )
            status = clock.status()
            if (clock.calibration_generation != generation or clock._source is not source
                    or status.get("trusted") is not True or status.get("provider") != source.provider_id
                    or not timedelta(0) <= reading.upper - reading.lower <= timedelta(
                        seconds=application._spec.schedule.max_clock_uncertainty_seconds)):
                _personal_failure("PERSONAL_TASK_EXECUTION_CLOCK_NOT_CURRENT")
            self._personal_execution.clock_generation = generation
        elif personal_task is not None:
            self._personal_task_clock_state(owner, resources, configuration, permit)
        else:
            # A same-source renewal can finish between roles. Keep the
            # issued clock owner and time bounds through the original expiry.
            self._trusted_clock_state(
                owner, resources, configuration, expires_at=permit._expires_at,
                expected_owner=permit._clock_ref(), minimum_generation=permit._clock_generation,
                expected_binding_id=permit._clock_binding_id,
                expected_provider_id=permit._clock_provider_id,
                issued_lower=permit._clock_issued_lower, issued_upper=permit._clock_issued_upper,
            )

    def _assert_permit(
        self, permit, *, resources, application, profile_lease, execution_policy,
        task, binding, snapshot, evidence,
    ):
        with self._lock:
            self._assert_permit_locked(
                permit, resources, application, profile_lease,
                task=task, binding=binding, snapshot=snapshot, evidence=evidence,
            )
        blockers = self._preflight(resources, application, profile_lease, execution_policy)
        if blockers:
            raise ValueError(blockers[0])

    @staticmethod
    def _read_attempted_roles(store, task_id: str, run_id: str | None) -> tuple[str, ...]:
        try:
            found = {
                row.get("role_id") for row in store.list_roles(run_id)
                if row.get("task_id") == task_id and row.get("role_id") in _MODEL_ROLE_IDS
            }
            if run_id is not None:
                found.update(
                    item["request"].get("role_id")
                    for item in store.list_requests(run_id)
                    if item.get("request", {}).get("task_id") == task_id
                    and item.get("attempts")
                )
            return tuple(sorted(role for role in found if role in _MODEL_ROLE_IDS))
        except Exception:
            return ()

    @staticmethod
    def _read_success_route_digests(store, task_id: str, run_id: str) -> tuple[str, ...]:
        try:
            routes = set()
            for item in store.list_requests(run_id):
                request = item["request"]
                terminal = item.get("result")
                if request.get("task_id") != task_id or not isinstance(terminal, Mapping):
                    continue
                selected = terminal.get("selected_attempt_id")
                for attempt in item.get("attempts", ()):
                    start = attempt.get("start")
                    if isinstance(start, Mapping) and start.get("attempt_id") == selected:
                        routes.add(start.get("route_digest"))
            return tuple(sorted(route for route in routes if type(route) is str and len(route) == 64))
        except Exception:
            return ()

    @classmethod
    def _within_task_interval(cls, value: object, task) -> bool:
        try:
            instant = cls._as_instant(value)
            start = cls._as_instant(task.created_at)
            expiry = cls._as_instant(task.expires_at)
            return start <= instant < expiry
        except Exception:
            return False

    @classmethod
    def _validate_run_receipt(
        cls, *, store, task, binding, final_id: str, usage_store,
        usage_grant_id: str, profile_lease, personal_task=False,
    ) -> bool:
        from aq_next.research.team_records import TeamRecordStore
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY, model_roles_for_strategy, validate_team_binding
        from aq_next.providers.budgeted import BudgetKind, BudgetStore
        from aq_next.paper_runtime_qualification import _read_only_owner_state

        if type(store) is not TeamRecordStore or type(usage_store) is not BudgetStore:
            return False
        try:
            persisted_binding = store.get_binding(binding["run_id"])
            if persisted_binding != binding:
                return False
            checked = validate_team_binding(persisted_binding)
            role_ids = model_roles_for_strategy(task.strategy_version)
            if (checked["task_id"] != task.task_id or checked["binding_hash"] != binding["binding_hash"]
                    or checked["strategy_version"] != task.strategy_version
                    or (personal_task and task.strategy_version == MARKET_PAPER_STRATEGY)):
                return False
            run = next((row for row in store.list_runs() if row.get("run_id") == binding["run_id"]), None)
            if (
                run is None or run.get("task_id") != task.task_id
                or run.get("team_binding_hash") != binding["binding_hash"]
                or run.get("status") != "COMPLETED" or run.get("result_id") != final_id
                or tuple(run.get("role_order", ())) != ("evidence_service", *role_ids)
                or not cls._within_task_interval(run.get("created_at"), task)
                or not cls._within_task_interval(run.get("completed_at"), task)
            ):
                return False
            role_rows = [row for row in store.list_roles(binding["run_id"]) if row.get("task_id") == task.task_id]
            completed_roles = {row.get("role_id") for row in role_rows if row.get("status") == "COMPLETED"}
            if not set(role_ids).issubset(completed_roles):
                return False
            requests = store.list_requests(binding["run_id"])
            if len(requests) != (4 * len(task.instrument_ids) + 1 if personal_task else len(role_ids)):
                return False
            request_roles = tuple(item["request"].get("role_id") for item in requests)
            if (set(request_roles) != set(role_ids)
                    or not personal_task and len(set(request_roles)) != len(role_ids)):
                return False
            usage_grant, usage_active, reservations = _read_only_owner_state(
                usage_store.path,
                lambda connection: usage_store._verify_integrity(connection, usage_grant_id),
                profile_lease=profile_lease,
                checkpointed=True,
            )
            expected_grant = binding.get("usage_grant", {})
            if (
                usage_grant.kind is not BudgetKind.MODEL or usage_active is not True
                or usage_grant.grant_id != usage_grant_id
                or usage_grant.grant_version != expected_grant.get("version")
                or usage_grant.account_id != expected_grant.get("account_id")
            ):
                return False
            reservation_by_attempt = {row["request_id"]: row for row in reservations}
            successful_roles = set()
            route_by_role = {
                row["role_id"]: {digest(route) for route in (row["primary"], *row["fallbacks"])}
                for row in binding["roles"]
            }
            for item in requests:
                request = item["request"]
                if (
                    request.get("task_id") != task.task_id
                    or request.get("run_id") != binding["run_id"]
                    or request.get("binding_hash") != binding["binding_hash"]
                    or request.get("role_id") not in role_ids
                    or type(request.get("request_id")) is not str or not request["request_id"]
                    or request.get("status") != "PREFLIGHTED"
                    or not cls._within_task_interval(request.get("created_at"), task)
                ):
                    return False
                if not item.get("attempts") or item.get("result", {}).get("status") != "SUCCEEDED":
                    return False
                terminal = item["result"]
                if (
                    terminal.get("request_id") != request["request_id"]
                    or terminal.get("run_id") != binding["run_id"]
                    or terminal.get("task_id") != task.task_id
                    or terminal.get("binding_hash") != binding["binding_hash"]
                    or terminal.get("role_id") != request["role_id"]
                ):
                    return False
                selected = terminal.get("selected_attempt_id")
                matching = []
                for attempt in item["attempts"]:
                    start = attempt["start"]
                    outcome = attempt["result"]
                    if (
                        start is None or start.get("record_schema") not in {
                            "AQN-TEAM-ROLE-ATTEMPT-START/2", "AQN-TEAM-ROLE-ATTEMPT-START/3",
                        }
                        or outcome is None
                        or start.get("request_id") != request.get("request_id")
                        or start.get("task_id") != task.task_id
                        or start.get("run_id") != binding["run_id"]
                        or start.get("binding_hash") != binding["binding_hash"]
                        or start.get("role_id") != request.get("role_id")
                        or start.get("route_digest") not in route_by_role[request["role_id"]]
                        or outcome.get("attempt_id") != start.get("attempt_id")
                        or outcome.get("request_id") != request.get("request_id")
                        or outcome.get("run_id") != binding["run_id"]
                        or outcome.get("task_id") != task.task_id
                        or outcome.get("binding_hash") != binding["binding_hash"]
                        or outcome.get("role_id") != request.get("role_id")
                        or not cls._within_task_interval(start.get("created_at"), task)
                        or not cls._within_task_interval(outcome.get("completed_at"), task)
                    ):
                        return False
                    if outcome.get("status") == "SUCCEEDED" and start.get("attempt_id") == selected:
                        if (
                            type(outcome.get("input_tokens")) is not int or outcome["input_tokens"] < 0
                            or type(outcome.get("output_tokens")) is not int or outcome["output_tokens"] < 0
                        ):
                            return False
                        reservation = reservation_by_attempt.get(start.get("attempt_id"))
                        if (
                            reservation is None
                            or reservation["status"] != "SUCCEEDED"
                            or reservation["payload_hash"] != start.get("budget_request_identity_hash")
                            or reservation["output_tokens"] != outcome.get("output_tokens")
                            or type(outcome.get("response_digest")) is not str
                            or digest(reservation["output"]) != outcome.get("response_digest")
                        ):
                            return False
                        matching.append(start)
                if len(matching) != 1:
                    return False
                successful_roles.add(request["role_id"])
            return successful_roles == set(role_ids)
        except Exception:
            return False

    def _receipt_current(
        self, receipt, *, resources, application, profile_lease, execution_policy,
        require_original_control_epoch: bool = False,
        failure_codes: list[str] | None = None,
    ) -> bool:
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

        owner = self._owner_ref()
        configuration = json.loads(owner._configuration_json) if owner is not None else {}
        runtime = getattr(application, "_runtime", None)
        requires_news = configuration.get("strategy_version") != MARKET_PAPER_STRATEGY
        require_control_epoch = (
            receipt.publication_generation is None or require_original_control_epoch
        )
        expected_generation = (
            receipt.publication_generation
            if receipt.publication_generation is not None else receipt.permit_generation
        )
        try:
            trusted_profile_id = _trusted_profile_id(
                application, profile_lease,
                expected_configuration_digest=configuration.get("digest"),
            )
        except Exception:
            trusted_profile_id = None
        if (
            owner is None or resources is not self._resources_ref()
            or self._application_ref is None or self._application_ref() is not application
            or receipt.configuration_digest != configuration.get("digest")
            or receipt.policy_digest != configuration.get("policy_digest")
            or receipt.lease_nonce is not getattr(profile_lease, "_close_lease_nonce", None)
            or receipt.profile_id != trusted_profile_id
            or receipt.account_id != configuration.get("account_id")
            or expected_generation != owner._generation
            or owner._retired or owner._revoked
            or (require_control_epoch and not self._control_is_current(
                application, receipt.control_gate, receipt.control_epoch,
            ))
            or getattr(application, "_closed", False) or getattr(application, "_closing", False)
            or getattr(runtime, "_closed", False)
            or getattr(resources, "_runtime_qualification_owner", None) is not owner
            or owner._resource_bindings.get("ledger_clock") is not receipt.clock_owner
        ):
            return False
        try:
            daily_scope_key = self._daily_scope_key()
            if daily_scope_key is None:
                if any((receipt.daily_scope_binding_json,
                        receipt.daily_scope_task_key,
                        receipt.qualified_scope_digest)):
                    return False
                with self._lock:
                    if self._receipt is not receipt:
                        return False
            else:
                if (
                    receipt.daily_scope_binding_json != daily_scope_key[0]
                    or receipt.daily_scope_task_key != daily_scope_key[1]
                    or type(receipt.qualified_scope_digest) is not str
                    or self._daily_scope_receipts.get(daily_scope_key) is not receipt
                ):
                    return False
                scope, _source_policy = self._model_probe_scope(
                    resources, application=application,
                    profile_lease=profile_lease,
                    execution_policy=execution_policy,
                )
                if scope.qualified_scope_digest != receipt.qualified_scope_digest:
                    return False
            profile_lease.assert_owner()
            with self._lock:
                if (
                    self._source_bucket().get("pit") is not receipt.pit_source_rights
                    or self._source_bucket().get("news") is not receipt.news_source_rights
                    or self._source_bucket().get("daily") is not receipt.daily_source_rights
                ):
                    return False
            if self._preflight(
                resources, application, profile_lease, execution_policy,
                allow_transient_clock=(receipt.publication_generation is not None),
            ):
                return False
            transient_clock_error = None
            try:
                self._trusted_clock_state(
                    owner, resources, configuration,
                    expires_at=(receipt.probe_expires_at if receipt.publication_generation is None else None),
                    expected_owner=receipt.clock_owner,
                    minimum_generation=receipt.clock_generation,
                    expected_binding_id=receipt.clock_binding_id,
                    expected_provider_id=receipt.clock_provider_id,
                    issued_lower=receipt.clock_issued_lower,
                    issued_upper=receipt.clock_issued_upper,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str and getattr(exc, "args", ()):
                    candidate = exc.args[0]
                    code = candidate if type(candidate) is str else None
                if (
                    receipt.publication_generation is not None
                    and code in {
                        "PAPER_TRUSTED_CLOCK_REALIGNING",
                        "PAPER_TRUSTED_CLOCK_REFRESHING",
                    }
                ):
                    # A published fact may cross a short hold from this same
                    # trusted clock. Continue every non-clock receipt check;
                    # only then report the exact hold to the qualification
                    # owner. Active permits and first publication never use
                    # this exception.
                    transient_clock_error = exc
                else:
                    raise
            runtime._verify_issued_snapshot(receipt.snapshot)
            if requires_news:
                receipt.news_capability.validate_evidence(
                    receipt.evidence, binding_hash=receipt.binding_hash,
                )
            elif (receipt.task.strategy_version != MARKET_PAPER_STRATEGY
                    or runtime._strategy_version != MARKET_PAPER_STRATEGY
                    or receipt.news_capability is not None or receipt.news_source_rights is not None):
                return False
            selected_routes = self._read_success_route_digests(
                resources.research_team_record_store, receipt.task_id, receipt.run_id,
            )
            if selected_routes != receipt.route_digests:
                return False
            from aq_next.providers.budgeted import BudgetedModelClient
            route_clients = resources.research_team_runner_factory._route_clients
            selected_clients = [route_clients.get(route_digest) for route_digest in selected_routes]
            usage_stores = {
                id(client.budget_store): client.budget_store
                for client in selected_clients if type(client) is BudgetedModelClient
            }
            if (
                not selected_clients
                or any(type(client) is not BudgetedModelClient for client in selected_clients)
                or len(usage_stores) != 1
            ):
                return False
            usage_store = next(iter(usage_stores.values()))
            route_client_bindings = tuple(
                (route_digest, route_clients.get(route_digest)) for route_digest in selected_routes
            )
            if route_client_bindings != receipt.route_clients or usage_store is not receipt.usage_store:
                return False
            valid = bool(
                receipt.binding.get("task_id") == receipt.task_id
                and receipt.binding.get("binding_hash") == receipt.binding_hash
                and receipt.binding.get("preset_digest") == receipt.configuration_digest
                and receipt.binding.get("usage_grant", {}).get("account_id") == receipt.account_id
                and self._validate_run_receipt(
                    store=resources.research_team_record_store,
                    task=receipt.task,
                    binding=receipt.binding,
                    final_id="model-qualification-" + receipt.task_id,
                    usage_store=usage_store,
                    usage_grant_id=configuration["model_grant_id"],
                    profile_lease=profile_lease,
                )
            )
            if not valid:
                return False
            with owner._lock:
                with self._lock:
                    if (
                        self._receipt_for_current_scope() is not receipt
                        or owner._generation != expected_generation
                        or owner._retired or owner._revoked
                        or owner._resource_bindings.get("ledger_clock") is not receipt.clock_owner
                        or self._source_bucket().get("pit") is not receipt.pit_source_rights
                        or self._source_bucket().get("news") is not receipt.news_source_rights
                        or self._source_bucket().get("daily") is not receipt.daily_source_rights
                        or (require_control_epoch and not self._control_is_current(
                            application, receipt.control_gate, receipt.control_epoch,
                        ))
                    ):
                        return False
            if transient_clock_error is not None:
                raise transient_clock_error
            return True
        except Exception as exc:
            if failure_codes is not None:
                code = getattr(exc, "code", None)
                if type(code) is not str and getattr(exc, "args", ()):
                    candidate = exc.args[0]
                    code = candidate if type(candidate) is str else None
                if type(code) is str:
                    failure_codes.append(code)
            return False


__all__ = ["InferenceQualificationProbeReport"]

