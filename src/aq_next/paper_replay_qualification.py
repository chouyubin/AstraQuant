"""Private two-time admission for source-qualified Paper replay.

The logical market timeline is supplied only by the original Snapshot and
market-data owners.  This module samples the original Windows NTP clock for
retrieval, dispatch, publication, and ledger-audit wall time; it never turns a
historical date into a ``ClockReading`` and never owns a second market clock,
Snapshot store, model runner, or Ledger.

Historical source owners are still being implemented.  Until the original
ObservedPaperMarketData owner returns and locally revalidates its opaque
SOURCE lineage capability, this lifecycle fails closed before invoking a
resolver or reader.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
import hashlib
import json
import re
from threading import RLock
from typing import Any
import weakref

from aq_next.contracts import digest


SELECTION_SCHEMA = "AQN-PAPER-HISTORICAL-REPLAY-SELECTION/1"
TIMELINE_ADMISSION_SCHEMA = "AQN-PAPER-REPLAY-TIMELINE-ADMISSION/1"
_OWNER_TOKEN = object()
_WALL_READ_TOKEN = object()
_SELECTION_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ|BJ)\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_ROLE_IDS = frozenset({
    "market_analyst", "fundamental_analyst", "news_announcement_analyst",
    "counter_reviewer", "synthesizer",
})
_WALL_STAGES = frozenset({
    "HISTORICAL_SOURCE_READ_BEGIN",
    "HISTORICAL_SOURCE_READ_END",
    "MODEL_ROLE_DISPATCH",
    "MODEL_ROLE_RECEIPT",
    "TASK_PUBLICATION",
    "LEDGER_COMMAND",
    "LEDGER_EVENT_COMMIT",
})
_SHANGHAI = timedelta(hours=8)


class PaperReplayQualificationError(RuntimeError):
    """Stable, non-secret failure from the original replay qualification owner."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _selection_body(
    *, target_date: str, market_as_of: datetime, knowledge_cutoff: datetime,
    symbols: tuple[str, ...],
) -> dict[str, Any]:
    return {
        "schema_id": SELECTION_SCHEMA,
        "target_date": target_date,
        "market_as_of": market_as_of.isoformat(),
        "knowledge_cutoff": knowledge_cutoff.isoformat(),
        "symbols": list(symbols),
    }


def _aware_shanghai(value: object) -> bool:
    return (
        type(value) is datetime
        and value.tzinfo is not None
        and value.utcoffset() == _SHANGHAI
    )


@dataclass(frozen=True)
class HistoricalReplaySelection:
    """Untrusted logical-time selection; it grants no source or execution right."""

    schema_id: str
    target_date: str
    market_as_of: datetime
    knowledge_cutoff: datetime
    symbols: tuple[str, ...]
    selection_digest: str

    def __post_init__(self) -> None:
        if (
            type(self.schema_id) is not str
            or self.schema_id != SELECTION_SCHEMA
            or type(self.target_date) is not str
            or len(self.target_date) != 10
            or type(self.symbols) is not tuple
            or not 1 <= len(self.symbols) <= 128
            or any(
                type(symbol) is not str or _SELECTION_SYMBOL.fullmatch(symbol) is None
                for symbol in self.symbols
            )
            or len(set(self.symbols)) != len(self.symbols)
            or not _aware_shanghai(self.market_as_of)
            or not _aware_shanghai(self.knowledge_cutoff)
            or type(self.selection_digest) is not str
            or _DIGEST.fullmatch(self.selection_digest) is None
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_SELECTION_INVALID")
        try:
            parsed_date = date.fromisoformat(self.target_date)
            if parsed_date.isoformat() != self.target_date:
                raise ValueError
        except ValueError as exc:
            raise PaperReplayQualificationError("PAPER_REPLAY_SELECTION_INVALID") from exc
        if (
            self.market_as_of.date() != parsed_date
            or self.market_as_of > self.knowledge_cutoff
            or self.knowledge_cutoff.date() != parsed_date
            or digest(_selection_body(
                target_date=self.target_date, market_as_of=self.market_as_of,
                knowledge_cutoff=self.knowledge_cutoff, symbols=self.symbols,
            )) != self.selection_digest
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_SELECTION_INVALID")

    @classmethod
    def build(
        cls, *, target_date: str, market_as_of: datetime,
        knowledge_cutoff: datetime, symbols: tuple[str, ...],
    ) -> "HistoricalReplaySelection":
        body = _selection_body(
            target_date=target_date, market_as_of=market_as_of,
            knowledge_cutoff=knowledge_cutoff, symbols=symbols,
        )
        return cls(
            schema_id=SELECTION_SCHEMA, target_date=target_date,
            market_as_of=market_as_of, knowledge_cutoff=knowledge_cutoff,
            symbols=symbols, selection_digest=digest(body),
        )


@dataclass(frozen=True)
class ReplayQualificationReport:
    state: str
    reason_codes: tuple[str, ...]
    selection_digest: str | None = None
    source_evidence_digest: str | None = None
    completed_role_ids: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": TIMELINE_ADMISSION_SCHEMA,
            "state": self.state,
            "reason_codes": list(self.reason_codes),
            "selection_digest": self.selection_digest,
            "source_evidence_digest": self.source_evidence_digest,
            "completed_role_ids": list(self.completed_role_ids),
            "broker_capability": False,
            "live_capability": False,
        }


class ReplayTimelineAdmission:
    """Opaque, one-attempt admission. It is not an order or Ledger capability."""

    __slots__ = (
        "_owner_ref", "_resources_ref", "_application_ref", "_runtime_ref",
        "_lease_ref", "_lease_nonce", "_market_owner_ref", "_clock_ref",
        "_policy_ref", "_selection", "_snapshot", "_lineage", "_task",
        "_task_id", "_attempt_id", "_configuration_digest",
        "_resource_binding_digest", "_source_evidence_digest", "_admission_id",
        "_control_gate_ref", "_control_epoch", "_token",
    )

    def __init__(
        self, *, owner, resources, application, runtime, profile_lease,
        market_owner, clock, execution_policy, selection, snapshot, lineage,
        task, attempt_id: str, configuration_digest: str,
        resource_binding_digest: str, source_evidence_digest: str,
        control_gate, control_epoch: int,
        _token: object,
    ) -> None:
        if _token is not _OWNER_TOKEN:
            raise PaperReplayQualificationError("PAPER_REPLAY_ADMISSION_PRIVATE")
        object.__setattr__(self, "_owner_ref", weakref.ref(owner))
        object.__setattr__(self, "_resources_ref", weakref.ref(resources))
        object.__setattr__(self, "_application_ref", weakref.ref(application))
        object.__setattr__(self, "_runtime_ref", weakref.ref(runtime))
        object.__setattr__(self, "_lease_ref", weakref.ref(profile_lease))
        object.__setattr__(self, "_lease_nonce", profile_lease._close_lease_nonce)
        object.__setattr__(self, "_market_owner_ref", weakref.ref(market_owner))
        object.__setattr__(self, "_clock_ref", weakref.ref(clock))
        object.__setattr__(self, "_policy_ref", weakref.ref(execution_policy))
        object.__setattr__(self, "_selection", selection)
        object.__setattr__(self, "_snapshot", snapshot)
        object.__setattr__(self, "_lineage", lineage)
        object.__setattr__(self, "_task", task)
        object.__setattr__(self, "_task_id", task.task_id)
        object.__setattr__(self, "_attempt_id", attempt_id)
        object.__setattr__(self, "_configuration_digest", configuration_digest)
        object.__setattr__(self, "_resource_binding_digest", resource_binding_digest)
        object.__setattr__(self, "_source_evidence_digest", source_evidence_digest)
        object.__setattr__(self, "_control_gate_ref", weakref.ref(control_gate))
        object.__setattr__(self, "_control_epoch", control_epoch)
        object.__setattr__(self, "_admission_id", hashlib.sha256(
            (selection.selection_digest + "|" + task.task_id + "|" + attempt_id + "|"
             + source_evidence_digest).encode("utf-8")
        ).hexdigest())
        object.__setattr__(self, "_token", _token)

    def __setattr__(self, _name, _value):
        raise TypeError("PAPER_REPLAY_ADMISSION_IMMUTABLE")

    def __repr__(self) -> str:
        return "<PaperReplayTimelineAdmission>"

    def __copy__(self):
        raise TypeError("PAPER_REPLAY_ADMISSION_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("PAPER_REPLAY_ADMISSION_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("PAPER_REPLAY_ADMISSION_UNSERIALIZABLE")


@dataclass
class _Attempt:
    task_id: str
    attempt_id: str
    selection: HistoricalReplaySelection
    resources: object
    application: object
    runtime: object
    profile_lease: object
    execution_policy: object
    market_owner: object
    clock: object
    configuration_digest: str
    resource_binding_digest: str
    clock_binding_id: str
    clock_provider_id: str
    started: bool = False
    source_started: bool = False
    source_finished: bool = False
    source_failed_after_start: bool = False
    revocation_errors: tuple[str, ...] = ()
    source_readings: list[object] = field(default_factory=list)
    last_wall_reading: object | None = None
    last_clock_generation: int | None = None
    control_gate: object | None = None
    control_epoch: int | None = None
    snapshot: object | None = None
    lineage: object | None = None
    admission: ReplayTimelineAdmission | None = None
    pending_roles: dict[str, str] = field(default_factory=dict)
    seen_role_requests: set[str] = field(default_factory=set)
    completed_roles: set[str] = field(default_factory=set)
    published: bool = False
    revoked: bool = False


class _ReplayTimelineOwner:
    """Owned by the existing Config/6 runtime-qualification owner."""

    def __init__(self, runtime_owner, resources, profile, *, _token: object):
        from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner

        if _token is not _OWNER_TOKEN or type(runtime_owner) is not _RuntimeQualificationOwner:
            raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_PRIVATE")
        self._runtime_owner_ref = weakref.ref(runtime_owner)
        self._resources_ref = weakref.ref(resources)
        self._profile = profile
        self._lock = RLock()
        self._attempts: dict[tuple[str, str], _Attempt] = {}
        self._admissions: dict[int, tuple[ReplayTimelineAdmission, _Attempt]] = {}
        self._retired = False
        self._generation = 0

    def retire(self) -> None:
        with self._lock:
            if self._retired:
                return
            self._retired = True
            self._generation += 1
            for _capability, attempt in self._admissions.values():
                attempt.revoked = True
            self._admissions.clear()
            for attempt in self._attempts.values():
                attempt.revoked = True
                attempt.pending_roles.clear()

    @staticmethod
    def _normalize_id(value: object, code: str) -> str:
        if (
            type(value) is not str or not value or value != value.strip()
            or len(value) > 128 or any(ord(char) < 0x20 for char in value)
        ):
            raise PaperReplayQualificationError(code)
        return value

    def _context(
        self, *, resources, application, profile_lease, execution_policy,
    ) -> dict[str, Any]:
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.execution.paper_default_policy import PaperDefaultPolicy
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources, WindowsNtpClock, _resolve_clock_source
        from aq_next.persistence.profile_lease import ProfileLease

        owner = self._runtime_owner_ref()
        if self._retired:
            raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_RETIRED")
        if (
            owner is None or type(resources) is not PaperRuntimeResources
            or type(application) is not PaperApplication or type(profile_lease) is not ProfileLease
            or type(execution_policy) is not PaperDefaultPolicy
            or self._resources_ref() is not resources
            or resources._runtime_qualification_owner is not owner
            or application._runtime_qualification_resources is not resources
            or getattr(application, "_runtime", None) is None
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_BINDING_INVALID")
        if application._profile_lease is not profile_lease:
            raise PaperReplayQualificationError("PAPER_REPLAY_LEASE_BINDING_INVALID")
        owner.assert_resources(resources)
        profile_lease.assert_owner()
        if profile_lease.profile_root.resolve(strict=True) != self._profile:
            raise PaperReplayQualificationError("PAPER_REPLAY_LEASE_BINDING_INVALID")
        runtime = application._runtime
        if (
            getattr(runtime, "_ledger", None) is None
            or getattr(runtime, "_ledger", None).profile_lease is not profile_lease
            or getattr(runtime, "_mode", None) != "PAPER"
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_RUNTIME_BINDING_INVALID")
        try:
            policy_manifest = execution_policy.manifest()
            configuration = json.loads(owner._configuration_json)
            execution_bundle = configuration[
                "daily_execution_bundle" if owner._daily else "execution_bundle"
            ]
            if (
                json.dumps(policy_manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
                != json.dumps(execution_bundle["policy_manifest"], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
                or execution_policy.policy_id != configuration["policy_id"]
            ):
                raise ValueError
        except Exception as exc:
            raise PaperReplayQualificationError("PAPER_REPLAY_POLICY_BINDING_INVALID") from exc

        resolver = resources.snapshot_resolver
        market_owner = getattr(resolver, "__self__", None)
        if (
            type(market_owner) is not ObservedPaperMarketData
            or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
            or ObservedPaperMarketData.is_bound_to_runtime(market_owner, runtime) is not True
            or getattr(market_owner, "_runtime", None) is not runtime
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_MARKET_OWNER_INVALID")

        clock = resources.ledger_clock
        if type(clock) is not WindowsNtpClock or getattr(runtime._ledger, "clock", None) is not clock:
            raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_NOT_READY")
        source = _resolve_clock_source(configuration.get("clock_binding_id"))
        if clock.provider_id != source.provider_id or clock._source != source:
            raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_BINDING_INVALID")
        binding = owner.binding(resources)
        try:
            resource_binding_digest = resources.historical_replay_resources_scope_digest(
                application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                raise PaperReplayQualificationError(code) from None
            raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_BINDING_INVALID") from None
        return {
            "owner": owner, "resources": resources, "application": application,
            "runtime": runtime, "profile_lease": profile_lease,
            "execution_policy": execution_policy, "market_owner": market_owner,
            "clock": clock, "source": source,
            "configuration": configuration,
            "configuration_digest": binding["configuration_digest"],
            "resource_binding_digest": resource_binding_digest,
        }

    @staticmethod
    def _control_state(application):
        from aq_next._paper_model_qualification import _InferenceQualificationLifecycle

        gate, epoch = _InferenceQualificationLifecycle._control_state(application)
        return gate, epoch

    @staticmethod
    def _control_is_current(application, gate, epoch) -> bool:
        from aq_next._paper_model_qualification import _InferenceQualificationLifecycle

        return _InferenceQualificationLifecycle._control_is_current(application, gate, epoch)

    @staticmethod
    def _read_clock(context) -> tuple[object, int]:
        from aq_next.persistence.ledger import ClockReading

        clock = context["clock"]
        generation_before = getattr(clock, "calibration_generation", None)
        reading = clock.commit_reading()
        generation_after = getattr(clock, "calibration_generation", None)
        source = context["source"]
        if (
            type(generation_before) is not int or generation_before < 1
            or generation_after != generation_before
            or type(reading) is not ClockReading
            or reading.origin != source.provider_id
            or type(reading.lower) is not datetime or type(reading.upper) is not datetime
            or reading.lower.tzinfo is None or reading.upper.tzinfo is None
            or reading.lower > reading.upper
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_NOT_READY")
        return reading, generation_before

    @staticmethod
    def _read_lineage_owner(context):
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        owner = context["market_owner"]
        resolver = getattr(ObservedPaperMarketData, "resolve_historical_snapshot", None)
        revalidate = getattr(ObservedPaperMarketData, "revalidate_historical_snapshot_lineage", None)
        revoke = getattr(ObservedPaperMarketData, "revoke_historical_snapshot_lineage", None)
        if not callable(resolver) or not callable(revalidate) or not callable(revoke):
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_OWNER_NOT_IMPLEMENTED")
        return resolver, revalidate, revoke

    def _validate_preflight(self, context, *, issue_rights: bool) -> None:
        inference_owner = context["owner"]._inference_qualification
        blockers = inference_owner._preflight(
            context["resources"], context["runtime"], context["application"],
            profile_lease=context["profile_lease"],
            execution_policy=context["execution_policy"],
            issue_rights=issue_rights, allow_transient_clock=False,
        )
        if blockers:
            raise PaperReplayQualificationError(blockers[0])

    def inspect(self, *, resources, application, profile_lease, execution_policy) -> ReplayQualificationReport:
        """Pure local inspection; does not issue rights, read snapshots or NTP."""
        try:
            context = self._context(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            _resolver, _revalidate, _revoke = self._read_lineage_owner(context)
            return ReplayQualificationReport(
                "NOT_READY", ("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED",),
            )
        except PaperReplayQualificationError as exc:
            return ReplayQualificationReport("NOT_READY", (exc.code,))
        except Exception:
            return ReplayQualificationReport("NOT_READY", ("PAPER_REPLAY_OWNER_BINDING_INVALID",))

    def sample_wall_reading(
        self, *, resources, application, profile_lease, execution_policy,
        task_id: str, attempt_id: str, stage: str,
    ):
        """Sample only the original NTP owner and track an attempt's wall interval.

        This public helper is restricted to the source-retrieval bracket.
        Later role/publication/ledger reads are only sampled by
        ``revalidate_admission`` after the exact admission and original
        source lineage have been rechecked. No logical replay date is an
        input to this method.
        """
        task_id = self._normalize_id(task_id, "PAPER_REPLAY_TASK_ID_INVALID")
        attempt_id = self._normalize_id(attempt_id, "PAPER_REPLAY_ATTEMPT_ID_INVALID")
        if stage not in {"HISTORICAL_SOURCE_READ_BEGIN", "HISTORICAL_SOURCE_READ_END"}:
            raise PaperReplayQualificationError("PAPER_REPLAY_WALL_STAGE_INVALID")

        context = self._context(
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        key = (task_id, attempt_id)
        control_gate, control_epoch = self._control_state(application)
        with self._lock:
            if self._retired:
                raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_RETIRED")
            attempt = self._attempts.get(key)
            if stage == "HISTORICAL_SOURCE_READ_BEGIN":
                if attempt is None:
                    raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_ATTEMPT_NOT_STARTED")
                if attempt.source_started or attempt.source_finished:
                    raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_RECEIPT_FIRST")
                attempt.source_started = True
                attempt.control_gate = control_gate
                attempt.control_epoch = control_epoch
            elif attempt is None:
                raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_ATTEMPT_NOT_STARTED")
            if (
                attempt.resources is not resources
                or attempt.application is not application
                or attempt.runtime is not context["runtime"]
                or attempt.profile_lease is not profile_lease
                or attempt.execution_policy is not execution_policy
                or attempt.market_owner is not context["market_owner"]
                or attempt.clock is not context["clock"]
                or attempt.configuration_digest != context["configuration_digest"]
                or attempt.resource_binding_digest != context["resource_binding_digest"]
                or attempt.control_gate is not control_gate
                or attempt.control_epoch != control_epoch
                or attempt.revoked
            ):
                attempt.revoked = True
                raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_BINDING_CHANGED")
            if stage == "HISTORICAL_SOURCE_READ_BEGIN":
                if not self._control_is_current(application, attempt.control_gate, attempt.control_epoch):
                    attempt.revoked = True
                    raise PaperReplayQualificationError("PAPER_REPLAY_OPERATOR_INTERVENTION")
            elif stage == "HISTORICAL_SOURCE_READ_END":
                if not attempt.source_started or attempt.source_finished or len(attempt.source_readings) != 1:
                    raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_INVALID")

        try:
            reading, generation = self._read_clock(context)
        except PaperReplayQualificationError:
            if stage == "HISTORICAL_SOURCE_READ_END":
                with self._lock:
                    attempt.source_failed_after_start = True
            raise

        with self._lock:
            attempt = self._attempts.get(key)
            if attempt is None or attempt.revoked:
                raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_REVOKED")
            previous = attempt.last_wall_reading
            if previous is not None and (
                reading.lower < previous.lower or reading.upper < previous.upper
            ):
                attempt.revoked = True
                raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_ROLLBACK")
            if attempt.last_clock_generation is not None and generation < attempt.last_clock_generation:
                attempt.revoked = True
                raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_ROLLBACK")
            attempt.last_wall_reading = reading
            attempt.last_clock_generation = generation
            if stage == "HISTORICAL_SOURCE_READ_BEGIN":
                attempt.source_readings.append(reading)
            elif stage == "HISTORICAL_SOURCE_READ_END":
                attempt.source_readings.append(reading)
                attempt.source_finished = True
        return reading

    def _sample_admitted_wall_reading(
        self, *, context, attempt, capability, stage: str,
        role_id: str | None = None, request_id: str | None = None,
        _token: object,
    ):
        if _token is not _WALL_READ_TOKEN or stage not in _WALL_STAGES:
            raise PaperReplayQualificationError("PAPER_REPLAY_WALL_READER_PRIVATE")
        if stage in {"MODEL_ROLE_DISPATCH", "MODEL_ROLE_RECEIPT"}:
            if role_id not in _ROLE_IDS or type(request_id) is not str or not request_id:
                raise PaperReplayQualificationError("PAPER_REPLAY_ROLE_BINDING_INVALID")
        elif role_id is not None or request_id is not None:
            raise PaperReplayQualificationError("PAPER_REPLAY_ROLE_BINDING_INVALID")
        with self._lock:
            self._validate_admission_locked(
                capability, attempt, context["resources"], context["application"],
                context["profile_lease"], context["execution_policy"],
            )
            if stage == "MODEL_ROLE_DISPATCH":
                if request_id in attempt.seen_role_requests:
                    raise PaperReplayQualificationError("PAPER_REPLAY_ROLE_RECEIPT_FIRST")
            elif stage == "MODEL_ROLE_RECEIPT":
                if attempt.pending_roles.get(request_id) != role_id:
                    raise PaperReplayQualificationError("PAPER_REPLAY_ROLE_RECEIPT_MISSING")
            elif stage == "TASK_PUBLICATION":
                if attempt.pending_roles or attempt.completed_roles != set(_ROLE_IDS):
                    attempt.revoked = True
                    raise PaperReplayQualificationError("PAPER_REPLAY_FIVE_ROLE_RECEIPT_INCOMPLETE")
            elif stage in {"LEDGER_COMMAND", "LEDGER_EVENT_COMMIT"}:
                if not attempt.published or attempt.pending_roles or attempt.completed_roles != set(_ROLE_IDS):
                    raise PaperReplayQualificationError("PAPER_REPLAY_TASK_PUBLICATION_REQUIRED")

        reading, generation = self._read_clock(context)
        if reading.upper >= datetime.fromisoformat(capability._task.expires_at):
            self.revoke_admission(capability)
            raise PaperReplayQualificationError("PAPER_REPLAY_TASK_EXPIRED")
        with self._lock:
            previous = attempt.last_wall_reading
            if previous is not None and (
                reading.lower < previous.lower or reading.upper < previous.upper
            ):
                attempt.revoked = True
                self._admissions.pop(id(capability), None)
                raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_ROLLBACK")
            if attempt.last_clock_generation is not None and generation < attempt.last_clock_generation:
                attempt.revoked = True
                self._admissions.pop(id(capability), None)
                raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_ROLLBACK")
            attempt.last_wall_reading = reading
            attempt.last_clock_generation = generation
            if stage == "MODEL_ROLE_DISPATCH":
                attempt.pending_roles[request_id] = role_id
                attempt.seen_role_requests.add(request_id)
            elif stage == "MODEL_ROLE_RECEIPT":
                attempt.pending_roles.pop(request_id, None)
                attempt.completed_roles.add(role_id)
            elif stage == "TASK_PUBLICATION":
                attempt.published = True
        return reading

    def resolve_source(
        self, selection, *, task_id, attempt_id, resources, application,
        profile_lease, execution_policy,
    ):
        """Resolve the original owner's exact historical snapshot, receipt-first."""
        if type(selection) is not HistoricalReplaySelection:
            raise PaperReplayQualificationError("PAPER_REPLAY_SELECTION_INVALID")
        task_id = self._normalize_id(task_id, "PAPER_REPLAY_TASK_ID_INVALID")
        attempt_id = self._normalize_id(attempt_id, "PAPER_REPLAY_ATTEMPT_ID_INVALID")
        context = self._context(
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        key = (task_id, attempt_id)
        with self._lock:
            existing = self._attempts.get(key)
            if existing is not None:
                if existing.selection is not selection and existing.selection != selection:
                    existing.revoked = True
                    raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_SELECTION_CHANGED")
                if existing.revoked:
                    raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_REVOKED")
                if existing.snapshot is not None and existing.lineage is not None:
                    return self._revalidate_source(existing, context)
                if existing.source_started:
                    existing.source_failed_after_start = True
                    raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_ATTEMPT_UNKNOWN")
        self._validate_preflight(context, issue_rights=True)
        resolver, _revalidate, _revoke = self._read_lineage_owner(context)
        control_gate, control_epoch = self._control_state(application)
        with self._lock:
            existing = self._attempts.get(key)
            if existing is None:
                self._attempts[key] = _Attempt(
                    task_id, attempt_id, selection, resources, application,
                    context["runtime"], profile_lease, execution_policy,
                    context["market_owner"], context["clock"],
                    context["configuration_digest"], context["resource_binding_digest"],
                    context["source"].binding_id, context["source"].provider_id,
                    started=True, control_gate=control_gate,
                    control_epoch=control_epoch,
                )
            elif existing.selection != selection or existing.source_started:
                raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_RECEIPT_FIRST")
        # The original Data owner performs source-rights checks before its
        # reader and calls sample_wall_reading() around actual source retrieval.
        def wall_reading_sampler(stage):
            return self.sample_wall_reading(
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                task_id=task_id, attempt_id=attempt_id, stage=stage,
            )

        try:
            result = resolver(
                context["market_owner"], selection,
                task_id=task_id, attempt_id=attempt_id,
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                _wall_reading_sampler=wall_reading_sampler,
            )
        except PaperReplayQualificationError:
            with self._lock:
                attempt = self._attempts.get(key)
                if attempt is not None:
                    if attempt.source_started:
                        attempt.source_failed_after_start = True
                    else:
                        self._attempts.pop(key, None)
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            with self._lock:
                attempt = self._attempts.get(key)
                if attempt is not None:
                    if attempt.source_started:
                        attempt.source_failed_after_start = True
                    else:
                        self._attempts.pop(key, None)
            if type(code) is str and code.startswith("PAPER_REPLAY_"):
                raise PaperReplayQualificationError(code) from None
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_READY") from None
        if type(result) is not tuple or len(result) != 2:
            with self._lock:
                attempt = self._attempts.get(key)
                if attempt is not None:
                    attempt.source_failed_after_start = attempt.source_started
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID")
        snapshot, lineage = result
        with self._lock:
            attempt = self._attempts.get(key)
            if attempt is None or not attempt.source_started or not attempt.source_finished:
                if attempt is not None:
                    attempt.source_failed_after_start = attempt.source_started
                raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_MISSING")
            attempt.selection = selection
            attempt.snapshot = snapshot
            attempt.lineage = lineage
        self._verify_lineage(context, selection, snapshot, lineage, key)
        return snapshot, lineage

    def _revalidate_source(self, attempt: _Attempt, context):
        self._verify_lineage(context, attempt.selection, attempt.snapshot, attempt.lineage,
                             (attempt.task_id, attempt.attempt_id))
        return attempt.snapshot, attempt.lineage

    def _poison_lineage(self, context, key, lineage) -> None:
        """Deny a failed source receipt locally before original-owner cleanup."""
        from aq_next.data.paper_market_data import ObservedPaperMarketData, HistoricalSnapshotLineage

        with self._lock:
            attempt = self._attempts.get(key)
            if attempt is not None:
                attempt.revoked = True
                attempt.source_failed_after_start = attempt.source_started
                attempt.pending_roles.clear()
                if attempt.admission is not None:
                    self._admissions.pop(id(attempt.admission), None)
        owner = context["market_owner"]
        if type(lineage) is not HistoricalSnapshotLineage or lineage._owner is not owner:
            return
        failures = []
        # Both methods deny their exact issued object before invoking cleanup.
        # A failing cleanup cannot revive the attempt or skip the other revoke.
        for revoke, capability in (
            (ObservedPaperMarketData.revoke_qualification_source_rights, lineage._source_rights),
            (ObservedPaperMarketData.revoke_historical_snapshot_lineage, lineage),
        ):
            try:
                revoke(owner, capability)
            except Exception as exc:
                code = getattr(exc, "code", None)
                failures.append(code if type(code) is str and code.startswith("PAPER_")
                                else "PAPER_REPLAY_HISTORICAL_SOURCE_REVOKE_FAILED")
        if failures and attempt is not None:
            with self._lock:
                attempt.revocation_errors += tuple(failures)

    def _verify_lineage(self, context, selection, snapshot, lineage, key) -> str:
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.data.snapshots import Snapshot

        if type(snapshot) is not Snapshot:
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SNAPSHOT_INVALID")
        runtime = context["runtime"]
        try:
            runtime._verify_issued_snapshot(snapshot)
        except Exception:
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SNAPSHOT_NOT_RUNTIME_ISSUED") from None
        capability_type = getattr(
            __import__("aq_next.data.paper_market_data", fromlist=["HistoricalSnapshotLineage"]),
            "HistoricalSnapshotLineage", None,
        )
        if type(capability_type) is not type or type(lineage) is not capability_type:
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_NOT_READY")
        record = getattr(snapshot, "lineage_record", None)
        readings = getattr(lineage, "actual_retrieval_readings", None)
        with self._lock:
            attempt = self._attempts.get(key)
            expected_readings = tuple(attempt.source_readings) if attempt is not None else ()
        if (
            type(record) is not getattr(
                __import__("aq_next.data.snapshots", fromlist=["HistoricalSnapshotLineageRecord"]),
                "HistoricalSnapshotLineageRecord", object,
            )
            or getattr(lineage, "qualification", None) != "SOURCE"
            or getattr(lineage, "snapshot_id", None) != snapshot.snapshot_id
            or getattr(lineage, "snapshot_content_digest", None) != snapshot.content_hash
            or getattr(lineage, "market_as_of", None) != selection.market_as_of
            or getattr(lineage, "knowledge_cutoff", None) != selection.knowledge_cutoff
            or getattr(lineage, "target_date", None) != selection.target_date
            or getattr(lineage, "symbols_digest", None) != digest(list(selection.symbols))
            or getattr(lineage, "record_digest", None) != getattr(record, "record_digest", None)
            or type(readings) is not tuple or len(readings) != 2
            or readings != expected_readings
            or any(type(item) is not type(expected_readings[0]) for item in readings)
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_INVALID")
        revalidate = ObservedPaperMarketData.revalidate_historical_snapshot_lineage
        try:
            checked = revalidate(
                context["market_owner"], lineage, snapshot, selection,
                resources=context["resources"], application=context["application"],
                profile_lease=context["profile_lease"],
                execution_policy=context["execution_policy"],
            )
        except Exception as exc:
            self._poison_lineage(context, key, lineage)
            code = getattr(exc, "code", None)
            raise PaperReplayQualificationError(
                code if type(code) is str and code.startswith("PAPER_REPLAY_")
                else "PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED"
            ) from None
        if checked is not lineage:
            self._poison_lineage(context, key, lineage)
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED")
        return digest({
            "schema": "AQN-PAPER-REPLAY-SOURCE-RECEIPT/1",
            "selection_digest": selection.selection_digest,
            "snapshot_hash": snapshot.content_hash,
            "record_digest": getattr(lineage, "record_digest", None),
            "source_revision_digest": getattr(lineage, "source_revision_digest", None),
            "availability_manifest_digest": getattr(lineage, "availability_manifest_digest", None),
            "source_generation": getattr(lineage, "source_generation", None),
            "rights_generation": getattr(lineage, "rights_generation", None),
            "revocation_generation": getattr(lineage, "revocation_generation", None),
        })

    def issue_admission(
        self, selection, snapshot, lineage, *, task, attempt_id,
        resources, application, profile_lease, execution_policy,
    ) -> ReplayTimelineAdmission:
        from aq_next.research.decision_pipeline import ResearchTask

        if type(selection) is not HistoricalReplaySelection or type(task) is not ResearchTask:
            raise PaperReplayQualificationError("PAPER_REPLAY_TASK_BINDING_INVALID")
        task_id = self._normalize_id(task.task_id, "PAPER_REPLAY_TASK_ID_INVALID")
        attempt_id = self._normalize_id(attempt_id, "PAPER_REPLAY_ATTEMPT_ID_INVALID")
        context = self._context(
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        self._validate_preflight(context, issue_rights=False)
        with self._lock:
            state = self._attempts.get((task_id, attempt_id))
            if state is None or state.revoked or state.selection != selection:
                raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_RECEIPT_REQUIRED")
            if state.admission is not None:
                self._validate_admission_locked(state.admission, state, resources, application, profile_lease, execution_policy)
                return state.admission
            if (
                not state.source_finished or state.snapshot is not snapshot
                or state.lineage is not lineage or state.source_failed_after_start
                or len(state.source_readings) != 2
            ):
                raise PaperReplayQualificationError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_INVALID")
        source_evidence_digest = self._verify_lineage(
            context, selection, snapshot, lineage, (task_id, attempt_id),
        )
        try:
            context["runtime"]._verify_issued_snapshot(snapshot)
            actual_task_snapshot_id = context["runtime"]._snapshot_ref(snapshot)
            task_created = datetime.fromisoformat(task.created_at)
            task_expires = datetime.fromisoformat(task.expires_at)
            expected_instrument_ids = context["runtime"]._instrument_ids(snapshot, selection.symbols)
            if (
                task.task_id != task_id
                or task.snapshot_id != actual_task_snapshot_id
                or task.instrument_ids != expected_instrument_ids
                or task_created.tzinfo is None or task_expires.tzinfo is None
                or task_created < state.source_readings[-1].upper
                or task_expires <= task_created
            ):
                raise ValueError
        except Exception:
            raise PaperReplayQualificationError("PAPER_REPLAY_TASK_BINDING_INVALID") from None
        try:
            reading, generation = self._read_clock(context)
            if reading.upper >= task_expires:
                raise PaperReplayQualificationError("PAPER_REPLAY_TASK_EXPIRED")
            if reading.lower < state.source_readings[-1].lower:
                raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_ROLLBACK")
        except PaperReplayQualificationError:
            raise
        except Exception:
            raise PaperReplayQualificationError("PAPER_REPLAY_WALL_CLOCK_NOT_READY") from None
        capability = ReplayTimelineAdmission(
            owner=self, resources=resources, application=application,
            runtime=context["runtime"], profile_lease=profile_lease,
            market_owner=context["market_owner"], clock=context["clock"],
            execution_policy=execution_policy, selection=selection,
            snapshot=snapshot, lineage=lineage, task=task, attempt_id=attempt_id,
            configuration_digest=context["configuration_digest"],
            resource_binding_digest=context["resource_binding_digest"],
            source_evidence_digest=source_evidence_digest, _token=_OWNER_TOKEN,
            control_gate=state.control_gate, control_epoch=state.control_epoch,
        )
        with self._lock:
            if state.revoked or state.admission is not None:
                raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_REVOKED")
            state.admission = capability
            state.last_wall_reading = reading
            state.last_clock_generation = generation
            self._admissions[id(capability)] = (capability, state)
        return capability

    def _validate_admission_locked(
        self, capability, attempt, resources, application, profile_lease, execution_policy,
    ) -> None:
        stored = self._admissions.get(id(capability)) if capability is not None else None
        if (
            type(capability) is not ReplayTimelineAdmission
            or stored is None or stored[0] is not capability or stored[1] is not attempt
            or capability._owner_ref() is not self
            or capability._resources_ref() is not resources
            or capability._application_ref() is not application
            or capability._runtime_ref() is not attempt.runtime
            or capability._lease_ref() is not profile_lease
            or capability._lease_nonce is not getattr(profile_lease, "_close_lease_nonce", None)
            or capability._market_owner_ref() is not attempt.market_owner
            or capability._clock_ref() is not attempt.clock
            or capability._policy_ref() is not execution_policy
            or capability._control_gate_ref() is not attempt.control_gate
            or capability._control_epoch != attempt.control_epoch
            or attempt.revoked
        ):
            raise PaperReplayQualificationError("PAPER_REPLAY_ADMISSION_INVALID")

    def revalidate_admission(
        self, capability, *, resources, application, profile_lease,
        execution_policy, task_id, attempt_id, stage, role_id=None,
        request_id=None, event_evidence=None,
    ) -> ReplayTimelineAdmission:
        task_id = self._normalize_id(task_id, "PAPER_REPLAY_TASK_ID_INVALID")
        attempt_id = self._normalize_id(attempt_id, "PAPER_REPLAY_ATTEMPT_ID_INVALID")
        key = (task_id, attempt_id)
        context = self._context(
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        self._validate_preflight(context, issue_rights=False)
        current_gate, current_epoch = self._control_state(application)
        with self._lock:
            state = self._attempts.get(key)
            self._validate_admission_locked(
                capability, state, resources, application,
                profile_lease, execution_policy,
            )
            if capability._task_id != task_id or capability._attempt_id != attempt_id:
                raise PaperReplayQualificationError("PAPER_REPLAY_ATTEMPT_BINDING_CHANGED")
            if (
                capability._configuration_digest != context["configuration_digest"]
                or capability._resource_binding_digest != context["resource_binding_digest"]
                or not self._control_is_current(
                    application, capability._control_gate_ref(), capability._control_epoch,
                )
                or current_gate is not capability._control_gate_ref()
                or current_epoch != capability._control_epoch
            ):
                state.revoked = True
                self._admissions.pop(id(capability), None)
                raise PaperReplayQualificationError("PAPER_REPLAY_ADMISSION_BINDING_CHANGED")

        source_evidence_digest = self._verify_lineage(
            context, capability._selection, capability._snapshot,
            capability._lineage, key,
        )
        if source_evidence_digest != capability._source_evidence_digest:
            self.revoke_admission(capability)
            raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_SOURCE_CHANGED")
        reading = self._sample_admitted_wall_reading(
            context=context, attempt=state, capability=capability,
            stage=stage, role_id=role_id, request_id=request_id,
            _token=_WALL_READ_TOKEN,
        )
        if stage == "LEDGER_EVENT_COMMIT":
            from aq_next.data.paper_market_data import ObservedPaperMarketData

            verifier = getattr(ObservedPaperMarketData, "revalidate_historical_timeline_event", None)
            if not callable(verifier) or event_evidence is None:
                self.revoke_admission(capability)
                raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_EVENT_OWNER_NOT_IMPLEMENTED")
            try:
                if verifier(
                    context["market_owner"], capability._lineage,
                    event_evidence, capability._selection,
                    resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                ) is not True:
                    raise ValueError
            except Exception:
                self.revoke_admission(capability)
                raise PaperReplayQualificationError("PAPER_REPLAY_HISTORICAL_EVENT_NOT_QUALIFIED") from None
        return capability

    def revoke_admission(self, capability) -> None:
        with self._lock:
            stored = self._admissions.get(id(capability)) if capability is not None else None
            if stored is None or stored[0] is not capability:
                return
            state = stored[1]
            state.revoked = True
            state.pending_roles.clear()
            self._admissions.pop(id(capability), None)

    def revoke_attempt(self, *, task_id: str, attempt_id: str) -> None:
        key = (task_id, attempt_id)
        with self._lock:
            attempt = self._attempts.get(key)
            if attempt is not None:
                attempt.revoked = True
                attempt.pending_roles.clear()
                if attempt.admission is not None:
                    self._admissions.pop(id(attempt.admission), None)


def _create_historical_replay_owner(runtime_owner, resources, profile):
    """Create the replay lifecycle only from its original runtime owner."""
    from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner

    if (
        type(runtime_owner) is not _RuntimeQualificationOwner
        or runtime_owner._resources_ref() is not resources
        or runtime_owner._profile != profile
    ):
        raise PaperReplayQualificationError("PAPER_REPLAY_OWNER_BINDING_INVALID")
    return _ReplayTimelineOwner(runtime_owner, resources, profile, _token=_OWNER_TOKEN)


__all__ = [
    "HistoricalReplaySelection",
    "PaperReplayQualificationError",
    "ReplayQualificationReport",
    "ReplayTimelineAdmission",
]
