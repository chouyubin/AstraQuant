"""Read-only model-input permissions for bytes in the original SnapshotStore.

Host registrations are trusted source adapters, never UI settings or persisted
permission claims. Their verifier must reread source/row evidence and current
usage rights (including expiry/revocation) locally on every call. An acquisition
receipt, declared provenance, public availability, or MODEL_QUALIFICATION grant
alone is insufficient. There are deliberately no default source registrations.
This module neither acquires data nor grants trading/qualification authority.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import re
from typing import Any, Callable, Mapping

from aq_next.data.snapshots import Snapshot, SnapshotImportError, SnapshotStore
from aq_next.persistence.profile_lease import ProfileLease


LOCAL_MODEL_INPUT = "LOCAL_MODEL_INPUT"
REMOTE_MODEL_INPUT = "REMOTE_MODEL_INPUT"
SCHEMA_ID = "AQN-SNAPSHOT-MODEL-INPUT/1"
_USES = frozenset((LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT))
_SHA256 = re.compile(r"[0-9a-f]{64}")
_INSTRUMENT = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}")
_FIELD = re.compile(r"[a-z][a-z0-9_]{0,63}")
_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,119}")
_SHANGHAI = timezone(timedelta(hours=8))
_TOKEN = object()
_MARKET_UNITS = {
    "open": "CNY_PER_SHARE", "high": "CNY_PER_SHARE",
    "low": "CNY_PER_SHARE", "close": "CNY_PER_SHARE", "volume": "SHARE",
    "amount_cny": "CNY", "turnover_rate_pct": "PERCENT",
}
# These names carry these units in the existing financial adapter contract.
# A registration still has to verify the source's units and conversion evidence.
_FINANCIAL_UNITS = {
    "revenue": "CNY", "net_profit": "CNY", "basic_eps": "CNY_PER_SHARE",
    "weighted_roe_pct": "PERCENT", "gross_margin_pct": "PERCENT",
    "net_margin_pct": "PERCENT", "debt_to_assets_pct": "PERCENT",
    "operating_cash_per_share": "CNY_PER_SHARE",
    "reported_net_profit": "CNY", "eps_ttm": "CNY_PER_SHARE",
}


class SnapshotModelInputError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _instant(value: datetime) -> datetime:
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() is None:
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_CUTOFF_INVALID")
    return value.astimezone(_SHANGHAI)


def _uses(value: tuple[str, ...]) -> tuple[str, ...]:
    if (type(value) is not tuple or not value or any(type(item) is not str for item in value)
            or len(set(value)) != len(value) or not set(value).issubset(_USES)):
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_USES_INVALID")
    return tuple(sorted(value))


@dataclass(frozen=True)
class SnapshotModelInputSelection:
    instrument_id: str
    domain: str
    fields: tuple[str, ...]
    price_basis: str = "RAW"


@dataclass(frozen=True)
class SnapshotModelInputRightsRequest:
    """Exact selected rows, their original owner, and non-authorizing identity.

The trusted verifier must establish source provenance for every selected row,
field, unit and adjustment, even for mixed-source MARKET snapshots. It must not
infer permission from ``snapshot.source.provider_id``. This identifier is only
used to route to the registered adapter. ``snapshot`` is a cold, untrusted-origin
read; ``records_json`` is the bounded point-in-time selection to be authorized.
"""
    snapshot_store: SnapshotStore = field(repr=False, compare=False)
    snapshot: Snapshot = field(repr=False, compare=False)
    binding_digest: str
    account_id: str
    configuration_digest: str
    knowledge_cutoff: str
    snapshot_knowledge_cutoff: str
    instrument_id: str
    domain: str
    field: str
    price_basis: str
    records_json: str
    required_uses: tuple[str, ...]
    source_bindings_json: str | None = None

    @property
    def request_digest(self) -> str:
        identity = {
            "schema_id": "AQN-SNAPSHOT-MODEL-INPUT-RIGHTS-REQUEST/1",
            "binding_digest": self.binding_digest,
            "account_id": self.account_id, "configuration_digest": self.configuration_digest,
            "snapshot_id": self.snapshot.snapshot_id, "revision_id": self.snapshot.revision_id,
            "content_hash": self.snapshot.content_hash, "knowledge_cutoff": self.knowledge_cutoff,
            "snapshot_knowledge_cutoff": self.snapshot_knowledge_cutoff,
            "instrument_id": self.instrument_id, "domain": self.domain, "field": self.field,
            "price_basis": self.price_basis, "records": json.loads(self.records_json),
            "required_uses": list(self.required_uses),
        }
        if self.source_bindings_json is not None:
            identity["source_bindings"] = json.loads(self.source_bindings_json)
        return _digest(identity)


@dataclass(frozen=True)
class SnapshotModelInputRightsEvidence:
    """Result of the trusted local verifier, not a user-supplied permission DTO.

The digests identify the exact verified source and rights evidence. Generations
must change when either rights or revocation state changes. The verifier checks
their current validity before returning; a digest by itself is not a grant.
"""
    request_digest: str
    allowed_uses: tuple[str, ...]
    source_evidence_digest: str
    rights_evidence_digest: str
    rights_generation: str
    revocation_generation: str


@dataclass(frozen=True)
class MinuteObservationModelInputRightsRequest:
    """Original local observation plus exact account/field/use binding, not a grant."""
    observation_store: Any = field(repr=False, compare=False)
    binding_digest: str
    account_id: str
    configuration_digest: str
    observation_id: str
    content_digest: str
    instrument_id: str
    field: str
    knowledge_cutoff: str
    records_json: str
    source_bindings_json: str
    required_uses: tuple[str, ...]

    @property
    def request_digest(self):
        return _digest({"schema_id": "AQN-MINUTE-MODEL-INPUT-RIGHTS-REQUEST/1",
            **{key: getattr(self, key) for key in ("binding_digest", "account_id", "configuration_digest",
                "observation_id", "content_digest", "instrument_id", "field", "knowledge_cutoff")},
            "records": json.loads(self.records_json), "source_bindings": json.loads(self.source_bindings_json),
            "required_uses": list(self.required_uses)})


@dataclass(frozen=True)
class MinuteObservationModelInputRightsEvidence(SnapshotModelInputRightsEvidence):
    # Only an existing host authority may establish units and availability;
    # the provider response, API credential, or local acquisition clock cannot.
    unit: str
    timestamp_basis: str
    available_at: tuple[str, ...]


@dataclass(frozen=True)
class SnapshotModelInputSourceRegistration:
    registration_id: str
    provider_id: str
    verify: Callable[[SnapshotModelInputRightsRequest], SnapshotModelInputRightsEvidence]
    local_payload_scope: Callable[[], Any] | None = None


@dataclass(frozen=True)
class SnapshotModelInputResolution:
    _payload_json: str = field(repr=False)
    capability: SnapshotModelInputDispatchCapability | None = field(repr=False)

    @property
    def status(self) -> str:
        return json.loads(self._payload_json)["status"]

    def as_dict(self) -> dict[str, Any]:
        return json.loads(self._payload_json)


@dataclass(frozen=True, init=False)
class SnapshotModelInputDispatchCapability:
    """Process-local authorization for one exact, frozen projected payload."""
    _registry: SnapshotModelInputRegistry = field(repr=False)
    _application: Any = field(repr=False)
    _binding: str = field(repr=False)
    _query: tuple = field(repr=False)
    _payload_json: str = field(repr=False)
    _invalidated: bool = field(repr=False)

    def __init__(self, *, registry, application, binding, query, payload_json, _token):
        if _token is not _TOKEN or type(registry) is not SnapshotModelInputRegistry:
            raise TypeError("original snapshot registry capability required")
        for key, value in (("_registry", registry), ("_application", application),
                           ("_binding", binding), ("_query", query), ("_payload_json", payload_json),
                           ("_invalidated", False)):
            object.__setattr__(self, key, value)

    def __reduce_ex__(self, _protocol):
        raise TypeError("snapshot model input capability cannot be serialized")

    def revalidate_for_dispatch(self, *, payload: Mapping[str, Any], required_uses: tuple[str, ...]) -> None:
        uses = _uses(required_uses)
        if self._invalidated:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_CAPABILITY_INVALIDATED")
        if _canonical(payload) != self._payload_json:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_PAYLOAD_CHANGED")
        frozen_uses = json.loads(self._payload_json)["required_uses"]
        if not set(uses).issubset(frozen_uses):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED")
        try:
            # Holding the original lease operation also fences close/restore.
            with self._registry._profile_lease.operation():
                binding, _, _ = self._registry._binding(self._application)
                if binding != self._binding:
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_OWNER_CHANGED")
                current = self._registry._resolve_payload(self._application, self._query)
                if _canonical(current) != self._payload_json:
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED")
                if self._registry._binding(self._application)[0] != self._binding:
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_OWNER_CHANGED")
        except SnapshotModelInputError:
            object.__setattr__(self, "_invalidated", True)
            raise
        except Exception as exc:
            object.__setattr__(self, "_invalidated", True)
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_REVALIDATION_FAILED") from exc


class SnapshotModelInputRegistry:
    """Host-assembled owner over the existing store; empty registrations deny.

Attach this exact instance to the original runtime resources as
``snapshot_model_input_registry``. Registered callbacks are local, read-only
authority dependencies supplied by the host, like the disclosure registry's
source adapters. No settings string, snapshot or receipt can register itself.
"""

    def __init__(self, *, snapshot_store: SnapshotStore, profile_lease: ProfileLease,
                 registrations: tuple[SnapshotModelInputSourceRegistration, ...] = ()):
        if (type(snapshot_store) is not SnapshotStore or type(profile_lease) is not ProfileLease
                or snapshot_store._profile_lease is not profile_lease):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_STORE_OWNER_MISMATCH")
        if type(registrations) is not tuple:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_REGISTRATIONS_INVALID")
        providers, ids = set(), set()
        for registration in registrations:
            if (type(registration) is not SnapshotModelInputSourceRegistration
                    or type(registration.registration_id) is not str
                    or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:@/-]{0,159}", registration.registration_id) is None
                    or type(registration.provider_id) is not str or not registration.provider_id.strip()
                    or len(registration.provider_id) > 160 or not callable(registration.verify)
                    or (registration.local_payload_scope is not None
                        and not callable(registration.local_payload_scope))
                    or registration.provider_id in providers or registration.registration_id in ids):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_REGISTRATIONS_INVALID")
            providers.add(registration.provider_id)
            ids.add(registration.registration_id)
        profile_lease.assert_owner()
        self._snapshot_store = snapshot_store
        self._profile_lease = profile_lease
        self._registrations = registrations

    def _binding(self, application: Any) -> tuple[str, str, str]:
        # Imports remain lazy: resources constructs this registry during startup.
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        self._profile_lease.assert_owner()
        resources = getattr(application, "_runtime_qualification_resources", None)
        runtime = getattr(application, "_runtime", None)
        spec = getattr(application, "_spec", None)
        account = getattr(spec, "account_id", None)
        config = getattr(application, "_account_configuration_digest", None)
        if (type(application) is not PaperApplication or type(resources) is not PaperRuntimeResources
                or getattr(application, "_profile_lease", None) is not self._profile_lease
                or getattr(resources, "snapshot_store", None) is not self._snapshot_store
                or getattr(resources, "snapshot_model_input_registry", None) is not self
                or getattr(runtime, "_snapshot_store", None) is not self._snapshot_store
                or getattr(runtime, "profile_lease", None) is not self._profile_lease
                or self._snapshot_store._profile_lease is not self._profile_lease
                or getattr(application, "_closed", True) or getattr(application, "_closing", True)
                or type(account) is not str or not account.strip()
                or type(config) is not str or _SHA256.fullmatch(config) is None
                or getattr(spec, "account_configuration_digest", None) != config):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_OWNER_MISMATCH")
        binding = _digest([
            id(self), id(application), id(runtime), id(resources), id(self._snapshot_store),
            id(self._profile_lease), self._profile_lease.lifecycle_generation, account, config,
            [(item.registration_id, item.provider_id, id(item), id(item.verify),
              id(item.local_payload_scope) if item.local_payload_scope is not None else None)
             for item in self._registrations],
        ])
        return binding, account, config

    def resolve(self, *, application: Any, snapshot_id: str, content_hash: str,
                knowledge_cutoff: datetime, selections: tuple[SnapshotModelInputSelection, ...],
                required_uses: tuple[str, ...] = (LOCAL_MODEL_INPUT,), max_records_per_field: int = 5,
                snapshot_knowledge_cutoff: datetime | None = None,
                market_day: date | None = None) -> SnapshotModelInputResolution:
        cutoff = _instant(knowledge_cutoff)
        stored_cutoff = _instant(snapshot_knowledge_cutoff) if snapshot_knowledge_cutoff is not None else cutoff
        uses = _uses(required_uses)
        # A market-day selection is bound to a model destination, never to the
        # machine it runs on: either recorded use keeps the same receipt shape.
        if market_day is not None and (
            type(market_day) is not date or market_day > cutoff.date()
            or not set(uses) <= {LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT}
        ):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_MARKET_DAY_INVALID")
        if (type(snapshot_id) is not str or not snapshot_id.strip() or len(snapshot_id) > 256
                or type(content_hash) is not str or _SHA256.fullmatch(content_hash) is None
                or type(max_records_per_field) is not int or not 1 <= max_records_per_field <= 20
                or type(selections) is not tuple or not 1 <= len(selections) <= 16):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_REQUEST_INVALID")
        seen = set()
        for selection in selections:
            if (type(selection) is not SnapshotModelInputSelection
                    or type(selection.instrument_id) is not str or _INSTRUMENT.fullmatch(selection.instrument_id) is None
                    or selection.domain not in ("MARKET", "FINANCIAL")
                    or selection.price_basis not in ("RAW", "RESEARCH_ADJUSTED")
                    or (selection.domain == "FINANCIAL" and selection.price_basis != "RAW")
                    or type(selection.fields) is not tuple or not 1 <= len(selection.fields) <= 16
                    or any(type(name) is not str or _FIELD.fullmatch(name) is None for name in selection.fields)
                    or len(set(selection.fields)) != len(selection.fields)):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SELECTION_INVALID")
            for name in selection.fields:
                key = (selection.instrument_id, selection.domain, selection.price_basis, name)
                if key in seen:
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SELECTION_INVALID")
                seen.add(key)
        if len({item.instrument_id for item in selections}) > 8:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SELECTION_INVALID")
        query = (snapshot_id, content_hash, cutoff, stored_cutoff, selections, uses, max_records_per_field, market_day)
        with self._profile_lease.operation():
            binding = self._binding(application)[0]
            payload = self._resolve_payload(application, query)
            if self._binding(application)[0] != binding:
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_OWNER_CHANGED")
            payload_json = _canonical(payload)
            capability = None
            if any(item["status"] == "AVAILABLE" for item in payload["fields"]):
                capability = SnapshotModelInputDispatchCapability(
                    registry=self, application=application, binding=binding, query=query,
                    payload_json=payload_json, _token=_TOKEN,
                )
            return SnapshotModelInputResolution(payload_json, capability)

    def resolve_minute_observation(self, *, application, observation_id, content_digest,
                                   instrument_id, fields, knowledge_cutoff,
                                   required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=20):
        from .ifind_minute_observations import COMBINED_FIELDS
        cutoff, uses = _instant(knowledge_cutoff), _uses(required_uses)
        if (type(observation_id) is not str or re.fullmatch(r"mrd_[a-f0-9]{32}", observation_id) is None
                or type(content_digest) is not str or _SHA256.fullmatch(content_digest) is None
                or type(instrument_id) is not str or _INSTRUMENT.fullmatch(instrument_id) is None
                or type(fields) is not tuple or not fields or len(fields) > 6
                or any(type(name) is not str or name not in COMBINED_FIELDS for name in fields)
                or len(set(fields)) != len(fields)
                or type(max_records_per_field) is not int or not 1 <= max_records_per_field <= 20):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_REQUEST_INVALID")
        query = ("IFIND_MINUTE_OBSERVATION", observation_id, content_digest, instrument_id,
                 fields, cutoff, uses, max_records_per_field)
        with self._profile_lease.operation():
            binding = self._binding(application)[0]
            payload = self._resolve_minute_payload(application, query)
            if self._binding(application)[0] != binding:
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_OWNER_CHANGED")
            encoded = _canonical(payload)
            capability = None
            if any(row["status"] == "AVAILABLE" for row in payload["fields"]):
                capability = SnapshotModelInputDispatchCapability(registry=self, application=application,
                    binding=binding, query=query, payload_json=encoded, _token=_TOKEN)
            return SnapshotModelInputResolution(encoded, capability)

    def _resolve_minute_payload(self, application, query):
        from .minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
        _, observation_id, content_digest, instrument, fields, cutoff, uses, limit = query
        binding, account, config = self._binding(application)
        store = MinuteReplayImportStore(self._profile_lease.profile_root, profile_lease=self._profile_lease)
        observation, error = None, None
        try:
            observation = store.read_ifind_minute_observation(observation_id)
            summary = observation["observation"]
            code, market = summary["symbol"].split(".")
            if summary["content_digest"] != content_digest or instrument != "CN." + market + "." + code:
                observation, error = None, "SNAPSHOT_MODEL_INPUT_IDENTITY_MISMATCH"
        except MinuteReplayImportError as exc:
            error = "SNAPSHOT_MODEL_INPUT_STORE_" + exc.code
        results = []
        registration = next((entry for entry in self._registrations if entry.provider_id == "IFIND"), None)
        for name in fields:
            result = {"instrument_id": instrument, "domain": "MINUTE_MARKET", "field": name,
                "price_basis": "RAW", "status": "NOT_READY", "reason_code": error,
                "records": [], "rights_evidence": None}
            results.append(result)
            if observation is None:
                continue
            records = [{"timestamp": row["timestamp"], "value": row[name]}
                       for row in observation["rows"] if row[name] is not None
                       and datetime.fromisoformat(row["timestamp"]) <= cutoff][-limit:]
            if not records:
                result["reason_code"] = "SNAPSHOT_MODEL_INPUT_FIELD_MISSING_OR_AFTER_CUTOFF"
                continue
            if registration is None:
                result["reason_code"] = "SNAPSHOT_MODEL_INPUT_IFIND_MINUTE_AUTHORITY_REQUIRED"
                continue
            request = MinuteObservationModelInputRightsRequest(store, binding, account, config,
                observation_id, content_digest, instrument, name, cutoff.isoformat(), _canonical(records),
                _canonical(observation["source"]), uses)
            try:
                evidence = registration.verify(request)
                if (type(evidence) is not MinuteObservationModelInputRightsEvidence
                        or evidence.request_digest != request.request_digest
                        or any(type(value) is not str or _SHA256.fullmatch(value) is None for value in
                               (evidence.source_evidence_digest, evidence.rights_evidence_digest))
                        or any(type(value) is not str or not value.strip() or len(value) > 160 for value in
                               (evidence.rights_generation, evidence.revocation_generation))
                        or type(evidence.unit) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", evidence.unit) is None
                        or evidence.unit in {"UNKNOWN", "UNVERIFIED", "PROVIDER_ORIGINAL"}
                        or evidence.timestamp_basis not in {"START", "END"}
                        or type(evidence.available_at) is not tuple or len(evidence.available_at) != len(records)):
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_MINUTE_EVIDENCE_INVALID")
                allowed = _uses(evidence.allowed_uses)
                if not set(uses).issubset(allowed):
                    raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED")
                qualified = []
                for row, available in zip(records, evidence.available_at):
                    if type(available) is not str:
                        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_MINUTE_AVAILABILITY_INVALID")
                    try:
                        stamp = _instant(datetime.fromisoformat(available.replace("Z", "+00:00")))
                    except Exception:
                        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_MINUTE_AVAILABILITY_INVALID") from None
                    earliest = datetime.fromisoformat(row["timestamp"]) + timedelta(seconds=60 if evidence.timestamp_basis == "START" else 0)
                    if stamp < earliest or stamp > cutoff:
                        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_FIELD_AFTER_CUTOFF")
                    qualified.append({**row, "unit": evidence.unit, "available_at": stamp.isoformat(),
                        "timestamp_basis": evidence.timestamp_basis, "price_basis": "RAW"})
                result.update(status="AVAILABLE", reason_code=None, records=qualified, rights_evidence={
                    "registration_id": registration.registration_id, "provider_id": "IFIND",
                    "request_digest": evidence.request_digest, "allowed_uses": list(allowed),
                    "source_evidence_digest": evidence.source_evidence_digest,
                    "rights_evidence_digest": evidence.rights_evidence_digest,
                    "rights_generation": evidence.rights_generation, "revocation_generation": evidence.revocation_generation})
            except SnapshotModelInputError as exc:
                result["reason_code"] = exc.code if _CODE.fullmatch(exc.code) else "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE"
            except Exception:
                result["reason_code"] = "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE"
        count = sum(row["status"] == "AVAILABLE" for row in results)
        return {"schema_id": "AQN-MINUTE-OBSERVATION-MODEL-INPUT/1", "account_id": account,
            "configuration_digest": config, "observation_id": observation_id, "content_digest": content_digest,
            "knowledge_cutoff": cutoff.isoformat(), "required_uses": list(uses), "max_records_per_field": limit,
            "status": "AVAILABLE" if count == len(results) else "PARTIAL" if count else "NOT_READY",
            "fields": results, "limitations": ["NOT_FULL_RESEARCH", "NOT_EXECUTION_QUALIFIED"]}

    def _resolve_payload(self, application: Any, query: tuple) -> dict[str, Any]:
        if len(query) == 8 and query[0] == "IFIND_MINUTE_OBSERVATION":
            return self._resolve_minute_payload(application, query)
        _, content_hash, _, stored_cutoff, _, _, _, market_day = query
        if market_day is None:
            return self._resolve_snapshot_payload(application, query)
        try:
            with self._snapshot_store._local_model_snapshot_read_scope(content_hash, stored_cutoff):
                return self._resolve_snapshot_payload(application, query)
        except SnapshotImportError as exc:
            code = exc.code if _CODE.fullmatch(exc.code) else "READ_FAILED"
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_STORE_" + code) from exc

    def _resolve_snapshot_payload(self, application: Any, query: tuple) -> dict[str, Any]:
        snapshot_id, content_hash, cutoff, stored_cutoff, selections, uses, limit, market_day = query
        binding, account, config = self._binding(application)
        snapshot, load_error = None, None
        try:
            snapshot = self._snapshot_store.load_imported_snapshot(content_hash, knowledge_cutoff=stored_cutoff)
            if snapshot.snapshot_id != snapshot_id:
                snapshot, load_error = None, "SNAPSHOT_MODEL_INPUT_IDENTITY_MISMATCH"
        except SnapshotImportError as exc:
            # Keep machine-readable original store failure without exposing paths.
            code = exc.code if _CODE.fullmatch(exc.code) else "READ_FAILED"
            load_error = "SNAPSHOT_MODEL_INPUT_STORE_" + code
        fields = []
        registration = (next((item for item in self._registrations
                              if item.provider_id == snapshot.source.provider_id), None)
                        if snapshot is not None else None)
        local_payload_scope = (registration.local_payload_scope
                               if registration is not None else None)

        if snapshot is not None and callable(local_payload_scope):
            prepared = []
            for selection in selections:
                for name in selection.fields:
                    result = {"instrument_id": selection.instrument_id, "domain": selection.domain,
                              "field": name, "price_basis": selection.price_basis,
                              "status": "NOT_READY", "reason_code": None,
                              "records": [], "rights_evidence": None}
                    selection_result = _select_records(snapshot, selection, name, cutoff, limit, market_day=market_day)
                    if selection_result[1] is not None:
                        result["reason_code"] = selection_result[1]
                    fields.append(result)
                    prepared.append((result, selection, name, selection_result))
            candidates = [item for item in prepared if item[3][1] is None]
            if candidates:
                try:
                    with local_payload_scope():
                        for result, selection, name, selection_result in prepared:
                            self._resolve_field(
                                result, snapshot, selection, name, cutoff, stored_cutoff,
                                uses, limit, binding, account, config, selection_result,
                            )
                except SnapshotModelInputError as exc:
                    code = (exc.code if _CODE.fullmatch(exc.code)
                            else "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE")
                    for result, _selection, _name, _selection_result in candidates:
                        result.update(status="NOT_READY", reason_code=code,
                                      records=[], rights_evidence=None)
            else:
                for result, selection, name, selection_result in prepared:
                    self._resolve_field(
                        result, snapshot, selection, name, cutoff, stored_cutoff,
                        uses, limit, binding, account, config, selection_result,
                    )
        else:
            for selection in selections:
                for name in selection.fields:
                    result = {"instrument_id": selection.instrument_id, "domain": selection.domain,
                              "field": name, "price_basis": selection.price_basis,
                              "status": "NOT_READY", "reason_code": load_error,
                              "records": [], "rights_evidence": None}
                    if snapshot is not None:
                        selected = _select_records(snapshot, selection, name, cutoff, limit, market_day=market_day)
                        self._resolve_field(
                            result, snapshot, selection, name, cutoff, stored_cutoff,
                            uses, limit, binding, account, config, selected,
                        )
                    fields.append(result)
        count = sum(item["status"] == "AVAILABLE" for item in fields)
        return {"schema_id": SCHEMA_ID, "account_id": account, "configuration_digest": config,
                "snapshot_id": snapshot_id, "content_hash": content_hash,
                "knowledge_cutoff": cutoff.isoformat(), "snapshot_knowledge_cutoff": stored_cutoff.isoformat(),
                "required_uses": list(uses), "max_records_per_field": limit,
                **({"market_day": market_day.isoformat()} if market_day is not None else {}),
                "status": "AVAILABLE" if count == len(fields) else "PARTIAL" if count else "NOT_READY",
                "fields": fields, "limitations": ["NOT_FULL_RESEARCH", "NOT_EXECUTION_QUALIFIED"]}

    def _resolve_field(self, result, snapshot, selection, name, cutoff, stored_cutoff,
                       uses, limit, binding, account, config, selection_result=None):
        records, reason = (_select_records(snapshot, selection, name, cutoff, limit)
                           if selection_result is None else selection_result)
        if reason:
            result["reason_code"] = reason
            return
        registration = next((item for item in self._registrations
                             if item.provider_id == snapshot.source.provider_id), None)
        if registration is None:
            result["reason_code"] = "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED"
            return
        request = SnapshotModelInputRightsRequest(
            self._snapshot_store, snapshot, binding, account, config, cutoff.isoformat(),
            stored_cutoff.isoformat(), selection.instrument_id, selection.domain, name,
            selection.price_basis, _canonical(records), uses,
        )
        try:
            evidence = registration.verify(request)
            if (type(evidence) is not SnapshotModelInputRightsEvidence
                    or evidence.request_digest != request.request_digest
                    or any(type(value) is not str or _SHA256.fullmatch(value) is None for value in
                           (evidence.source_evidence_digest, evidence.rights_evidence_digest))
                    or any(type(value) is not str or not value.strip() or len(value) > 160 for value in
                           (evidence.rights_generation, evidence.revocation_generation))):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_INVALID")
            allowed = _uses(evidence.allowed_uses)
            if not set(uses).issubset(allowed):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED")
        except SnapshotModelInputError as exc:
            result["reason_code"] = exc.code if _CODE.fullmatch(exc.code) else "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE"
            return
        except Exception:
            result["reason_code"] = "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE"
            return
        result.update(status="AVAILABLE", reason_code=None, records=records, rights_evidence={
            "registration_id": registration.registration_id, "provider_id": registration.provider_id,
            "request_digest": evidence.request_digest, "allowed_uses": list(allowed),
            "source_evidence_digest": evidence.source_evidence_digest,
            "rights_evidence_digest": evidence.rights_evidence_digest,
            "rights_generation": evidence.rights_generation,
            "revocation_generation": evidence.revocation_generation,
        })


def _select_records(snapshot, selection, name, cutoff, limit, *, market_day=None):
    if selection.instrument_id not in {item.instrument_id for item in snapshot.instruments}:
        return [], "SNAPSHOT_MODEL_INPUT_INSTRUMENT_MISSING"
    units = _MARKET_UNITS if selection.domain == "MARKET" else _FINANCIAL_UNITS
    if name not in units:
        return [], "SNAPSHOT_MODEL_INPUT_FIELD_UNIT_UNSUPPORTED"
    records, future = [], False
    if selection.domain == "MARKET":
        rows = snapshot.raw_prices if selection.price_basis == "RAW" else snapshot.research_prices
        for row in rows:
            if row.instrument_id != selection.instrument_id:
                continue
            value = getattr(row, name)
            if value is None:
                continue
            if row.available_at > cutoff or row.trade_date > cutoff.date():
                future = True
                continue
            if market_day is not None and row.trade_date != market_day:
                continue
            record = {"value": str(value), "unit": units[name], "trade_date": row.trade_date.isoformat(),
                      "available_at": row.available_at.isoformat(), "price_basis": selection.price_basis}
            if selection.price_basis == "RESEARCH_ADJUSTED":
                record["adjustment_version"] = row.adjustment_version
            records.append(record)
        records.sort(key=lambda item: (item["trade_date"], item["available_at"]))
    else:
        for row in snapshot.financials:
            if row.instrument_id != selection.instrument_id or name not in dict(row.fields):
                continue
            if row.available_at > cutoff or row.published_at > cutoff or row.period_end > cutoff.date():
                future = True
                continue
            if market_day is not None and (
                row.period_end > market_day or row.published_at.astimezone(_SHANGHAI).date() > market_day
            ):
                continue
            records.append({"value": str(dict(row.fields)[name]), "unit": units[name],
                            "period_end": row.period_end.isoformat(), "published_at": row.published_at.isoformat(),
                            "available_at": row.available_at.isoformat()})
        records.sort(key=lambda item: (item["period_end"], item["available_at"]))
    if not records:
        # The original parser already drops future rows at the stored cutoff.
        # Without a retained matching row, do not misreport them as absent.
        filtered_domain = "prices." if selection.domain == "MARKET" else "financials["
        parser_filtered = any(issue.code == "FUTURE_DATA_EXCLUDED" and issue.path.startswith(filtered_domain)
                              for issue in snapshot.issues)
        reason = ("SNAPSHOT_MODEL_INPUT_FIELD_AFTER_CUTOFF" if future else
                  "SNAPSHOT_MODEL_INPUT_FIELD_MISSING_OR_AFTER_CUTOFF" if parser_filtered else
                  "SNAPSHOT_MODEL_INPUT_FIELD_MISSING")
        return [], reason
    return records[-limit:], None


def _verified_reader_evidence(request, projection, reader, missing):
    if reader is None:
        raise SnapshotModelInputError(missing)
    bound = replace(request, source_bindings_json=_canonical(projection))
    evidence = reader(bound)
    if (type(evidence) is not SnapshotModelInputRightsEvidence
            or evidence.request_digest != bound.request_digest
            or any(type(value) is not str or _SHA256.fullmatch(value) is None
                   for value in (evidence.source_evidence_digest, evidence.rights_evidence_digest))
            or any(type(value) is not str or not value.strip() or len(value) > 160
                   for value in (evidence.rights_generation, evidence.revocation_generation))):
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_INVALID")
    allowed = _uses(evidence.allowed_uses)
    if not set(request.required_uses).issubset(allowed):
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED")
    return replace(evidence, request_digest=request.request_digest, allowed_uses=allowed,
                   source_evidence_digest=_digest({"source_bindings": projection,
                       "authority_source_evidence_digest": evidence.source_evidence_digest}))


def build_baostock_snapshot_model_input_registrations(*, financial_verify=None):
    """Exact current-profit selection; local use still needs the real owner."""
    from aq_next.data import baostock_observed_financials as bs

    if financial_verify is not None and not callable(financial_verify):
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_RIGHTS_VERIFIER_INVALID")

    def verify(request):
        from aq_next.data.snapshot_source_evidence import SnapshotSourceEvidenceError, project_snapshot_model_input_evidence

        if (type(request) is not SnapshotModelInputRightsRequest or request.source_bindings_json is not None
                or request.domain != "FINANCIAL" or request.price_basis != "RAW"
                or type(request.field) is not str or request.field not in bs.FIELD_SOURCES
                or not set(_uses(request.required_uses)) <= {LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT}):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_BAOSTOCK_REQUEST_INVALID")
        try:
            projection = project_snapshot_model_input_evidence(request.snapshot, instrument_id=request.instrument_id,
                domain=request.domain, field=request.field, price_basis=request.price_basis,
                records_json=request.records_json, knowledge_cutoff=request.knowledge_cutoff)
        except SnapshotSourceEvidenceError as exc:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_" + exc.code) from None
        for selected in projection["records"]:
            source = selected["source"]
            if tuple(source.get(k) for k in ("provider_id", "provider_contract_id", "upstream")) != (
                bs.PROVIDER_ID, bs.SOURCE_RESPONSE_CONTRACT, bs.SOURCE_NAME,
            ):
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SOURCE_CONTRACT_UNSUPPORTED")
        result = _verified_reader_evidence(request, projection, financial_verify,
                                          "SNAPSHOT_MODEL_INPUT_BAOSTOCK_FINANCIAL_RIGHTS_VERIFIER_REQUIRED")
        if not set(request.required_uses).issubset(result.allowed_uses):
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED")
        return result

    return tuple(SnapshotModelInputSourceRegistration(registration_id, provider_id, verify)
                 for registration_id, provider_id in (
                     ("baostock-profit-model-input:ef:1", "efinance-eastmoney@0.5.9"),
                     ("baostock-profit-model-input:ak:1", "akshare-tencent-sina@1.18.95")))


def build_eastmoney_snapshot_model_input_registrations(
    *,
    market_verify: Callable[[SnapshotModelInputRightsRequest], SnapshotModelInputRightsEvidence] | None = None,
    financial_verify: Callable[[SnapshotModelInputRightsRequest], SnapshotModelInputRightsEvidence] | None = None,
) -> tuple[SnapshotModelInputSourceRegistration, ...]:
    """Bind original EF/F10 row evidence to the host's existing rights readers.

    The two readers are independent trusted host dependencies. On every call
    they must verify the actual source's authenticity, requested uses and
    current validity/revocation, including source-clock limitations. They
    receive the original request with a non-authorizing source_bindings_json
    projection; response bodies remain in request.snapshot's cold manifest.
    Neither a configured API key nor MODEL_QUALIFICATION supplies these readers.

    Registrations route EF and AK snapshot containers, because an F10 row can
    occur inside either. The selected rows themselves must be the exact EF
    MARKET or F10 FINANCIAL contract. Other sources are not inferred from the
    container label. Missing readers refuse only their dependent field.
    """
    if any(value is not None and not callable(value) for value in (market_verify, financial_verify)):
        raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_RIGHTS_VERIFIER_INVALID")

    def verify(request: SnapshotModelInputRightsRequest) -> SnapshotModelInputRightsEvidence:
        from aq_next.data.snapshot_source_evidence import (
            SnapshotSourceEvidenceError, project_snapshot_model_input_evidence,
        )

        if type(request) is not SnapshotModelInputRightsRequest or request.source_bindings_json is not None:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_REQUEST_INVALID")
        try:
            projection = project_snapshot_model_input_evidence(
                request.snapshot, instrument_id=request.instrument_id,
                domain=request.domain, field=request.field, price_basis=request.price_basis,
                records_json=request.records_json, knowledge_cutoff=request.knowledge_cutoff,
            )
        except SnapshotSourceEvidenceError as exc:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_" + exc.code) from None
        if request.domain == "MARKET":
            expected = ("efinance-eastmoney@0.5.9", "efinance-eastmoney@0.5.9", "EASTMONEY")
            reader = market_verify
            missing = "SNAPSHOT_MODEL_INPUT_EF_MARKET_RIGHTS_VERIFIER_REQUIRED"
        elif request.domain == "FINANCIAL":
            expected = ("eastmoney-f10-main-financials@public-v1",
                        "AQN-EASTMONEY-F10-FINANCIAL-RESPONSE/1", "EASTMONEY_F10_PUBLIC_AGGREGATOR")
            reader = financial_verify
            missing = "SNAPSHOT_MODEL_INPUT_F10_FINANCIAL_RIGHTS_VERIFIER_REQUIRED"
        else:
            raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SELECTION_INVALID")
        for selected in projection["records"]:
            source = selected["source"]
            if tuple(source.get(key) for key in ("provider_id", "provider_contract_id", "upstream")) != expected:
                raise SnapshotModelInputError("SNAPSHOT_MODEL_INPUT_SOURCE_CONTRACT_UNSUPPORTED")
        # Bind the verified selection and the authority's independent source
        # evidence to the original registry request. This digest grants nothing;
        # uses and current rights remain exactly the reader's checked decision.
        return _verified_reader_evidence(request, projection, reader, missing)

    return tuple(
        SnapshotModelInputSourceRegistration(registration_id, provider_id, verify)
        for registration_id, provider_id in (
            ("eastmoney-snapshot-model-input:ef:1", "efinance-eastmoney@0.5.9"),
            ("eastmoney-snapshot-model-input:ak:1", "akshare-tencent-sina@1.18.95"),
        )
    )
