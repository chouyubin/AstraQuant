"""Read saved account snapshots for bounded, explicitly limited research.

Snapshot integrity and point-in-time parsing establish local source facts, not
permission to transmit those facts to a model. Only the original data owner's
model-input authority may admit source values; the default remains a precise
per-instrument/domain gap. This adapter never acquires or refreshes data.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from copy import deepcopy
import json
import re
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.contracts import digest
from aq_next.data.snapshots import Snapshot, SnapshotImportError, SnapshotStore
from aq_next.persistence.profile_lease import ProfileLease

_HASH = re.compile(r"[0-9a-f]{64}")
_INSTRUMENT = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}")
_MAX_SNAPSHOTS = 32
_MAX_INSTRUMENTS = 8
_KINDS = ("MARKET", "FINANCIAL")
_MINUTE_FIELDS = ("open", "high", "low", "close", "volume_raw", "amount_raw")
_MARKET_FIELDS = ("open", "high", "low", "close", "volume", "amount_cny", "turnover_rate_pct")
_FINANCIAL_FIELDS = (
    "revenue", "net_profit", "basic_eps", "weighted_roe_pct", "gross_margin_pct",
    "net_margin_pct", "debt_to_assets_pct", "operating_cash_per_share",
)


def _financial_fields(snapshot, instrument_id):
    rows = tuple(row for row in snapshot.financials if row.instrument_id == instrument_id)
    if rows and all(dict(row.provenance).get("schema") == "AQN-FINANCIAL-PROVENANCE/3" for row in rows):
        return ("reported_net_profit", "eps_ttm")
    return _FINANCIAL_FIELDS


class LimitedSourceError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _domain_facts(snapshot: Snapshot, instrument_id: str, kind: str, cutoff: datetime) -> dict[str, Any]:
    """Return local diagnostics only: no prices, financial values or raw body."""
    if kind == "MARKET":
        original_rows = tuple(row for row in snapshot.raw_prices if row.instrument_id == instrument_id)
        raw = tuple(row for row in snapshot.raw_prices if row.instrument_id == instrument_id
                    and row.available_at <= cutoff and row.trade_date <= cutoff.date())
        adjusted = tuple(row for row in snapshot.research_prices if row.instrument_id == instrument_id
                         and row.available_at <= cutoff and row.trade_date <= cutoff.date())
        rows = raw
        fields = tuple(name for name in _MARKET_FIELDS if any(getattr(row, name) is not None for row in rows))
        excluded = tuple(row for row in original_rows if row.available_at > cutoff or row.trade_date > cutoff.date())
        future_fields = {name for name in _MARKET_FIELDS if any(getattr(row, name) is not None for row in excluded)}
        rank = (max((row.trade_date.isoformat() for row in rows), default=""),
                max((row.available_at for row in rows), default=snapshot.snapshot_at), snapshot.snapshot_at)
        extra = {"raw_price_rows": len(raw), "research_price_rows": len(adjusted)}
        expected = _MARKET_FIELDS
    else:
        original_rows = tuple(row for row in snapshot.financials if row.instrument_id == instrument_id)
        rows = tuple(row for row in snapshot.financials if row.instrument_id == instrument_id
                     and row.period_end <= cutoff.date() and row.published_at <= row.available_at <= cutoff)
        fields = tuple(sorted({key for row in rows for key, _value in row.fields}))
        excluded = tuple(row for row in original_rows
                         if row.period_end > cutoff.date() or row.published_at > cutoff or row.available_at > cutoff)
        future_fields = {key for row in excluded for key, _value in row.fields}
        rank = (max((row.period_end.isoformat() for row in rows), default=""),
                max((row.available_at for row in rows), default=snapshot.snapshot_at), snapshot.snapshot_at)
        extra = {"financial_reports": len(rows),
                 "reports_with_provenance": sum(bool(row.provenance) for row in rows)}
        expected = _financial_fields(snapshot, instrument_id)
    return {
        "rank": rank, "record_count": len(rows), "excluded_future_rows": len(original_rows) - len(rows),
        "excluded_future_fields": sorted(future_fields),
        "available_fields": list(fields),
        "missing_fields": [field for field in expected if field not in fields],
        "available_at": max((row.available_at for row in rows), default=None), **extra,
    }


def collect_saved_analysis_sources(
    *, snapshot_store: SnapshotStore, profile_lease: ProfileLease,
    account_id: str, configuration_digest: str, snapshot_hashes: tuple[str, ...],
    instrument_ids: tuple[str, ...], knowledge_cutoff: datetime,
    required_uses: tuple[str, ...], application: Any, registry: Any,
    snapshot_ids: Mapping[str, str] | None = None,
    snapshot_cutoffs: Mapping[str, datetime] | None = None,
    assert_current: Callable[[], Any] | None = None,
    minute_window_start: datetime | None = None,
    market_only: bool = False,
) -> dict[str, Any]:
    """Inspect up to 32 caller-known hashes and eight selected instruments.

    The caller supplies references retained by its original account Runtime;
    this module never calls a provider or rebuilds an owner. An explicit minute
    window also permits bounded discovery through the original observation store.
    Bounds are visible in ``snapshot_scope`` and ``research_scope``. Candidate
    ordering supplied by the caller determines the inspected 32; selection
    within that set uses each instrument/domain's latest cutoff-safe facts.
    """
    if (type(snapshot_store) is not SnapshotStore or type(profile_lease) is not ProfileLease
            or snapshot_store._profile_lease is not profile_lease):
        raise LimitedSourceError("LIMITED_SOURCE_STORE_LEASE_MISMATCH")
    if (type(account_id) is not str or not 1 <= len(account_id.strip()) <= 128
            or type(configuration_digest) is not str or _HASH.fullmatch(configuration_digest) is None):
        raise LimitedSourceError("LIMITED_SOURCE_ACCOUNT_BINDING_INVALID")
    if (type(snapshot_hashes) is not tuple or any(type(item) is not str or _HASH.fullmatch(item) is None
                                               for item in snapshot_hashes)
            or len(set(snapshot_hashes)) != len(snapshot_hashes)):
        raise LimitedSourceError("LIMITED_SOURCE_SNAPSHOT_REFERENCES_INVALID")
    if (type(instrument_ids) is not tuple
            or any(type(item) is not str or _INSTRUMENT.fullmatch(item) is None for item in instrument_ids)
            or len(set(instrument_ids)) != len(instrument_ids)):
        raise LimitedSourceError("LIMITED_SOURCE_INSTRUMENTS_INVALID")
    if (not isinstance(knowledge_cutoff, datetime) or knowledge_cutoff.tzinfo is None
            or knowledge_cutoff.utcoffset() is None):
        raise LimitedSourceError("LIMITED_SOURCE_CUTOFF_INVALID")
    if (type(required_uses) is not tuple or not required_uses or len(required_uses) > 8
            or any(type(item) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", item) is None
                   for item in required_uses) or len(set(required_uses)) != len(required_uses)):
        raise LimitedSourceError("LIMITED_SOURCE_USES_INVALID")
    kinds = ("MARKET",) if market_only else _KINDS
    snapshot_ids = {} if snapshot_ids is None else snapshot_ids
    snapshot_cutoffs = {} if snapshot_cutoffs is None else snapshot_cutoffs
    if (not isinstance(snapshot_ids, Mapping) or not isinstance(snapshot_cutoffs, Mapping)
            or any(key not in snapshot_hashes or type(value) is not str or not value
                   for key, value in snapshot_ids.items())
            or any(key not in snapshot_hashes or not isinstance(value, datetime)
                   or value.tzinfo is None or value.utcoffset() is None
                   for key, value in snapshot_cutoffs.items())):
        raise LimitedSourceError("LIMITED_SOURCE_SNAPSHOT_REFERENCES_INVALID")

    def current() -> None:
        profile_lease.assert_owner()
        if assert_current is not None:
            assert_current()

    current()
    cutoff = knowledge_cutoff.astimezone(ZoneInfo("Asia/Shanghai"))
    if minute_window_start is not None and (
            not isinstance(minute_window_start, datetime) or minute_window_start.tzinfo is None
            or minute_window_start.utcoffset() is None or minute_window_start > cutoff):
        raise LimitedSourceError("LIMITED_SOURCE_MINUTE_WINDOW_INVALID")
    selected_hashes = snapshot_hashes[:_MAX_SNAPSHOTS]
    selected_symbols = instrument_ids[:_MAX_INSTRUMENTS]
    snapshots, diagnostics, future_symbols, future_domains = [], [], set(), set()
    future_fields_by_domain = {}
    unknown_cutoff = False
    read_errors = []
    for content_hash in selected_hashes if selected_symbols else ():
        current()
        if content_hash not in snapshot_cutoffs:
            unknown_cutoff = True
            diagnostics.append({"snapshot_hash": content_hash, "status": "NOT_PROVIDED",
                                "error_code": "SAVED_SNAPSHOT_CUTOFF_UNVERIFIED"})
            continue
        try:
            original_cutoff = snapshot_cutoffs[content_hash].astimezone(ZoneInfo("Asia/Shanghai"))
            snapshot = snapshot_store.load_imported_snapshot(content_hash, knowledge_cutoff=original_cutoff)
            if content_hash in snapshot_ids and snapshot.snapshot_id != snapshot_ids[content_hash]:
                raise SnapshotImportError("SNAPSHOT_REFERENCE_MISMATCH", "saved snapshot id differs from the account reference")
        except SnapshotImportError as exc:
            read_errors.append(exc.code)
            diagnostics.append({"snapshot_hash": content_hash, "status": "UNAVAILABLE", "error_code": exc.code})
            continue
        current()
        if snapshot.snapshot_at > cutoff:
            future_symbols.update(row.instrument_id for row in snapshot.instruments)
            for symbol in selected_symbols:
                for kind in kinds:
                    facts = _domain_facts(snapshot, symbol, kind, cutoff)
                    future_fields_by_domain.setdefault((symbol, kind), set()).update(
                        facts["available_fields"] + facts["excluded_future_fields"]
                    )
            diagnostics.append({"snapshot_hash": content_hash, "status": "NOT_PROVIDED",
                                "error_code": "SNAPSHOT_AFTER_KNOWLEDGE_CUTOFF",
                                "snapshot_at": snapshot.snapshot_at.isoformat()})
            continue
        snapshots.append(snapshot)
        diagnostics.append({"snapshot_hash": content_hash, "status": "READ_VERIFIED",
                            "error_code": None, "snapshot_at": snapshot.snapshot_at.isoformat(),
                            "issues": [{"code": row.code, "path": row.path} for row in snapshot.issues]})

    resolved, dispatch_material = {}, {}

    def resolve(snapshot, *, instrument_id=None, kind=None, fields=None):
        cache_key = (snapshot.content_hash, instrument_id, kind, fields)
        if cache_key in resolved:
            return resolved[cache_key]
        current()
        if registry is None:
            result = (None, None, "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED")
        else:
            from aq_next.data.snapshot_model_input import (
                SnapshotModelInputRegistry, SnapshotModelInputResolution, SnapshotModelInputSelection,
            )
            if type(registry) is not SnapshotModelInputRegistry:
                raise LimitedSourceError("LIMITED_SOURCE_REGISTRY_OWNER_INVALID")
            if registry._snapshot_store is not snapshot_store or registry._profile_lease is not profile_lease:
                raise LimitedSourceError("LIMITED_SOURCE_REGISTRY_OWNER_INVALID")
            selections = (SnapshotModelInputSelection(
                instrument_id=instrument_id, domain=kind, fields=fields, price_basis="RAW",
            ),) if fields is not None else tuple(
                SnapshotModelInputSelection(
                    instrument_id=symbol, domain=kind,
                    fields=_MARKET_FIELDS if kind == "MARKET" else _financial_fields(snapshot, symbol),
                    price_basis="RAW",
                )
                for symbol in selected_symbols for kind in kinds
                if symbol in {row.instrument_id for row in snapshot.instruments}
            )
            try:
                resolution = registry.resolve(
                    application=application, snapshot_id=snapshot.snapshot_id, content_hash=snapshot.content_hash,
                    knowledge_cutoff=cutoff, snapshot_knowledge_cutoff=snapshot_cutoffs.get(snapshot.content_hash),
                    selections=selections, required_uses=required_uses, max_records_per_field=1,
                )
                if type(resolution) is not SnapshotModelInputResolution:
                    raise LimitedSourceError("LIMITED_SOURCE_RESOLUTION_OWNER_INVALID")
                payload = resolution.as_dict()
                if (payload.get("account_id") != account_id or payload.get("configuration_digest") != configuration_digest
                        or payload.get("content_hash") != snapshot.content_hash
                        or payload.get("snapshot_id") != snapshot.snapshot_id):
                    raise LimitedSourceError("LIMITED_SOURCE_RESOLUTION_BINDING_MISMATCH")
                result = (payload, resolution.capability, None)
            except LimitedSourceError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", code) is None:
                    code = "SNAPSHOT_MODEL_INPUT_RESOLUTION_FAILED"
                result = (None, None, code)
        current()
        resolved[cache_key] = result
        return result

    entries, summary = [], []
    for symbol in selected_symbols:
        for kind in kinds:
            candidates = []
            for snapshot in snapshots:
                if symbol not in {row.instrument_id for row in snapshot.instruments}:
                    continue
                facts = _domain_facts(snapshot, symbol, kind, cutoff)
                if facts["excluded_future_rows"]:
                    future_domains.add((symbol, kind))
                    future_fields_by_domain.setdefault((symbol, kind), set()).update(facts["excluded_future_fields"])
                if facts["record_count"]:
                    candidates.append((facts["rank"], snapshot.content_hash, snapshot, facts))
            candidates.sort(key=lambda row: row[:2], reverse=True)
            choice = candidates[0] if candidates else None
            source_value, capability, source_payload = None, None, None
            field_rows, resolution_error = [], None
            unavailable_newer = False
            for candidate in candidates:
                payload, candidate_capability, error = resolve(candidate[2])
                candidate_fields = [] if payload is None else [
                    row for row in payload.get("fields", ())
                    if row.get("instrument_id") == symbol and row.get("domain") == kind
                ]
                approved = [row for row in candidate_fields if row.get("status") == "AVAILABLE" and row.get("records")]
                if candidate is candidates[0]:
                    field_rows, resolution_error = candidate_fields, error
                if candidate_capability is None or not approved:
                    unavailable_newer = True
                    continue
                # Freeze only fields this domain will actually send. A grant
                # change on an unused instrument/domain/field must not revoke
                # an unrelated admitted projection from the same snapshot.
                narrow_payload, narrow_capability, narrow_error = resolve(
                    candidate[2], instrument_id=symbol, kind=kind,
                    fields=tuple(row["field"] for row in approved),
                )
                narrow_fields = [] if narrow_payload is None else narrow_payload.get("fields", [])
                if (narrow_capability is None or not narrow_fields
                        or any(row.get("status") != "AVAILABLE" or not row.get("records") for row in narrow_fields)):
                    if candidate is candidates[0]:
                        resolution_error = narrow_error or next(
                            (row.get("reason_code") for row in narrow_fields if row.get("reason_code")),
                            "SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED",
                        )
                    unavailable_newer = True
                    continue
                choice, field_rows = candidate, candidate_fields
                capability, source_payload = narrow_capability, deepcopy(narrow_payload)
                source_value = {
                    "snapshot_id": candidate[2].snapshot_id, "snapshot_content_hash": candidate[2].content_hash,
                    "knowledge_cutoff": cutoff.isoformat(), "domain": kind, "fields": deepcopy(narrow_fields),
                }
                break
            if choice is not None:
                _rank, _hash, snapshot, facts = choice
                status = "AVAILABLE" if source_value is not None else "NOT_QUALIFIED"
                reasons = [] if source_value is not None else [f"{kind}_MODEL_INPUT_RIGHTS_UNVERIFIED"]
                if resolution_error and source_value is None:
                    reasons.append(resolution_error)
                missing_reasons = list(dict.fromkeys(
                    row["reason_code"] for row in field_rows if row.get("status") != "AVAILABLE"
                    and type(row.get("reason_code")) is str
                ))
                reasons.extend(missing_reasons)
                if source_value is not None and missing_reasons:
                    reasons.insert(0, "PARTIAL_FIELD_COVERAGE")
                if source_value is not None and unavailable_newer:
                    reasons.append("NEWER_SNAPSHOT_INPUT_NOT_AUTHORIZED")
                facts = {key: value for key, value in facts.items() if key != "rank"}
                facts["available_at"] = facts["available_at"].isoformat()
                metadata = {"snapshot_content_hash": snapshot.content_hash, "snapshot_id": snapshot.snapshot_id,
                            "revision_id": snapshot.revision_id, "observed_at": snapshot.snapshot_at.isoformat(),
                            "provider_id": snapshot.source.provider_id,
                            "source_origin": snapshot.source.origin.value, **facts}
            else:
                status = "UNAVAILABLE" if read_errors else "NOT_PROVIDED"
                reasons = (["SAVED_SNAPSHOT_READ_FAILED"] if read_errors
                           else ["SAVED_SNAPSHOT_NOT_PROVIDED"] if not selected_hashes
                           else ["FUTURE_DATA_EXCLUDED"] if symbol in future_symbols or (symbol, kind) in future_domains
                           else ["SAVED_SNAPSHOT_CUTOFF_UNVERIFIED"] if unknown_cutoff
                           else ["MARKET_RAW_DATA_NOT_PRESENT_AT_CUTOFF"] if kind == "MARKET"
                           else ["FINANCIAL_DATA_NOT_PRESENT_AT_CUTOFF"])
                metadata = {"record_count": 0, "available_fields": [],
                            "excluded_future_fields": sorted(future_fields_by_domain.get((symbol, kind), ())),
                            "missing_fields": list(_MARKET_FIELDS if kind == "MARKET" else _FINANCIAL_FIELDS)}
            if len(snapshot_hashes) > _MAX_SNAPSHOTS:
                reasons.append("SNAPSHOT_CANDIDATES_NOT_EXAMINED")
            expected_fields = (_MARKET_FIELDS if kind == "MARKET" else
                               _financial_fields(choice[2], symbol) if choice is not None else _FINANCIAL_FIELDS)
            by_field = {row["field"]: row for row in field_rows}
            unknown_field_reason = None
            if choice is None:
                unknown_field_reason = next((reason for reason in reasons if reason in {
                    "SAVED_SNAPSHOT_READ_FAILED", "SAVED_SNAPSHOT_NOT_PROVIDED",
                    "SAVED_SNAPSHOT_CUTOFF_UNVERIFIED", "SNAPSHOT_CANDIDATES_NOT_EXAMINED",
                }), None)
            metadata["field_status"] = [
                {"field": field,
                 "status": "AVAILABLE" if source_value is not None and by_field.get(field, {}).get("status") == "AVAILABLE"
                           else "NOT_QUALIFIED" if field in metadata.get("available_fields", ()) else "NOT_PROVIDED",
                 "limitations": [] if source_value is not None and by_field.get(field, {}).get("status") == "AVAILABLE"
                                 else [by_field.get(field, {}).get("reason_code") or (
                                     f"{kind}_MODEL_INPUT_RIGHTS_UNVERIFIED" if field in metadata.get("available_fields", ())
                                     else "FUTURE_DATA_EXCLUDED" if field in metadata.get("excluded_future_fields", ())
                                     else unknown_field_reason if unknown_field_reason is not None
                                     else "FIELD_NOT_IN_SAVED_SNAPSHOT"
                                 )]}
                for field in expected_fields
            ]
            evidence_ref = "saved-analysis:" + digest({
                "account_id": account_id, "configuration_digest": configuration_digest,
                "snapshot_hash": metadata.get("snapshot_content_hash"), "instrument_id": symbol, "kind": kind,
                "knowledge_cutoff": cutoff.isoformat(), "value": source_value,
            })
            entry = {"evidence_ref": evidence_ref, "kind": kind, "status": status,
                     "instrument_id": symbol, "value": source_value, "model_input_authorized": source_value is not None,
                     "limitations": list(dict.fromkeys(reasons))}
            entries.append(entry)
            summary.append({key: value for key, value in entry.items() if key != "value"} | metadata)
            if source_value is not None:
                frozen_entry = json.dumps(entry, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                dispatch_material[evidence_ref] = (capability, source_payload, frozen_entry)

    minute_scope = []
    if minute_window_start is not None:
        for symbol in selected_symbols:
            entry, metadata, material, scope = _saved_minute_source(
                snapshot_store=snapshot_store, profile_lease=profile_lease, registry=registry,
                application=application, account_id=account_id, configuration_digest=configuration_digest,
                instrument_id=symbol, start=minute_window_start, cutoff=cutoff,
                required_uses=required_uses, current=current,
            )
            entries.append(entry)
            summary.append({key: value for key, value in entry.items() if key != "value"} | metadata)
            minute_scope.append(scope)
            if material is not None:
                capability, payload = material
                frozen = json.dumps(entry, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                dispatch_material[entry["evidence_ref"]] = (capability, payload, frozen)

    if not selected_symbols:
        for kind in kinds:
            entry = {"evidence_ref": "saved-analysis:empty:" + kind.lower(), "kind": kind,
                     "status": "NOT_PROVIDED", "instrument_id": None, "value": None,
                     "model_input_authorized": False, "limitations": ["ANALYSIS_SECURITY_SCOPE_EMPTY"]}
            entries.append(entry)
            summary.append({key: value for key, value in entry.items() if key != "value"})

    def assert_model_input_current(evidence_refs: tuple[str, ...], *, entries: tuple[Mapping[str, Any], ...]) -> None:
        current()
        if (type(evidence_refs) is not tuple or len(set(evidence_refs)) != len(evidence_refs)
                or any(type(reference) is not str or reference not in dispatch_material for reference in evidence_refs)
                or type(entries) is not tuple or len(entries) != len(evidence_refs)
                or any(not isinstance(entry, Mapping) for entry in entries)):
            raise LimitedSourceError("LIMITED_SOURCE_DISPATCH_REFERENCES_INVALID")
        try:
            actual = {entry["evidence_ref"]: json.dumps(dict(entry), sort_keys=True, ensure_ascii=False,
                                                      separators=(",", ":"), allow_nan=False) for entry in entries}
            if (len(actual) != len(entries) or set(actual) != set(evidence_refs)
                    or any(actual[reference] != dispatch_material[reference][2] for reference in evidence_refs)):
                raise ValueError()
        except (ValueError, TypeError, KeyError, RecursionError):
            raise LimitedSourceError("LIMITED_SOURCE_DISPATCH_ENTRY_CHANGED") from None
        checked = set()
        for reference in evidence_refs:
            capability, payload, _entry = dispatch_material[reference]
            if id(capability) not in checked:
                current()
                capability.revalidate_for_dispatch(payload=deepcopy(payload), required_uses=required_uses)
                checked.add(id(capability))
        current()

    current()
    limitations = ["LIMITED_ANALYSIS_ONLY", "NO_TRADING_OR_HOLD_QUALIFICATION"]
    if not selected_symbols:
        limitations.append("ANALYSIS_SECURITY_SCOPE_EMPTY")
    if len(snapshot_hashes) > _MAX_SNAPSHOTS:
        limitations.append("SNAPSHOT_CANDIDATES_NOT_EXAMINED")
    if len(instrument_ids) > _MAX_INSTRUMENTS:
        limitations.append("ANALYSIS_INSTRUMENT_LIMIT_REACHED")
    return {
        "entries": entries,
        "source_summary": {"knowledge_cutoff": cutoff.isoformat(), "entries": summary, "limitations": limitations},
        "assert_model_input_current": assert_model_input_current,
        "research_scope": {"selected_symbols": list(selected_symbols), "total_symbols": len(instrument_ids),
                           "not_scanned_this_batch": list(instrument_ids[_MAX_INSTRUMENTS:])},
        "snapshot_scope": {"inspected_hashes": list(selected_hashes) if selected_symbols else [], "total_candidates": len(snapshot_hashes),
                           "not_checked_hashes": list(snapshot_hashes[_MAX_SNAPSHOTS:]) if selected_symbols else list(snapshot_hashes),
                           "candidates": diagnostics},
        "minute_scope": minute_scope,
        "limitations": limitations,
    }


def _saved_minute_source(*, snapshot_store, profile_lease, registry, application, account_id,
                         configuration_digest, instrument_id, start, cutoff, required_uses, current):
    """Admit original minute fields only through the existing registry capability.

    Discovery is a bounded local observation window, not a daily candle source,
    complete catalog, freshness claim, or permission to transmit any raw value.
    """
    from aq_next.data.minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
    from aq_next.data.snapshot_model_input import SnapshotModelInputRegistry, SnapshotModelInputResolution, SnapshotModelInputError

    current()
    if registry is not None and (type(registry) is not SnapshotModelInputRegistry
            or registry._profile_lease is not profile_lease or registry._snapshot_store is not snapshot_store):
        raise LimitedSourceError("LIMITED_SOURCE_REGISTRY_OWNER_INVALID")
    begin = start.astimezone(ZoneInfo("Asia/Shanghai")).replace(second=0, microsecond=0)
    if begin < start:
        begin += timedelta(minutes=1)
    finish = cutoff.replace(second=0, microsecond=0)
    metadata = {"provider_id": "IFIND", "domain": "MINUTE_MARKET", "period": "1m",
                "discovery_start": begin.isoformat(), "discovery_end": finish.isoformat(),
                "discovery_scope": "BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY"}
    reasons = ["MINUTE_OBSERVATION_NOT_DAILY", "NOT_EXECUTION_QUALIFIED",
               "BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY"]
    scope = {"instrument_id": instrument_id, **metadata, "candidates": []}
    candidates, source_value, material, field_rows = [], None, None, []
    failure = None
    symbol = instrument_id[6:] + "." + instrument_id[3:5]
    store = MinuteReplayImportStore(profile_lease.profile_root, profile_lease=profile_lease)
    try:
        discovered = store.discover_ifind_minute_observations(
            symbol=symbol, start=begin.isoformat(), end=finish.isoformat(), limit=20, scan_limit=256)
        candidates = discovered["observations"]
        metadata["discovery_truncated"] = discovered["truncated"]
        scope.update(scanned_count=discovered["scanned_count"], scan_limit=discovered["scan_limit"],
                     truncated=discovered["truncated"], omitted_matching_count=discovered["omitted_matching_count"],
                     unavailable=discovered["unavailable"])
        if discovered["truncated"]:
            reasons.append("MINUTE_CANDIDATES_NOT_EXAMINED")
        if discovered["unavailable"]:
            reasons.append("MINUTE_OBSERVATION_READ_FAILED")
    except MinuteReplayImportError as exc:
        failure = exc.code
    current()

    def resolve(candidate, fields):
        current()
        resolution = registry.resolve_minute_observation(
            application=application, observation_id=candidate["observation_id"],
            content_digest=candidate["content_digest"], instrument_id=instrument_id, fields=fields,
            knowledge_cutoff=cutoff, required_uses=required_uses, max_records_per_field=20)
        current()
        if type(resolution) is not SnapshotModelInputResolution:
            raise LimitedSourceError("LIMITED_SOURCE_RESOLUTION_OWNER_INVALID")
        payload = resolution.as_dict()
        if (payload.get("schema_id") != "AQN-MINUTE-OBSERVATION-MODEL-INPUT/1"
                or payload.get("account_id") != account_id or payload.get("configuration_digest") != configuration_digest
                or payload.get("observation_id") != candidate["observation_id"]
                or payload.get("content_digest") != candidate["content_digest"]):
            raise LimitedSourceError("LIMITED_SOURCE_RESOLUTION_BINDING_MISMATCH")
        return payload, resolution.capability

    chosen = None
    for candidate in candidates:
        current()
        diagnostic = {"observation_id": candidate["observation_id"], "content_digest": candidate["content_digest"]}
        scope["candidates"].append(diagnostic)
        # Local acquisition must already exist at this research cutoff, not just
        # contain an older bar timestamp. Missing provenance cannot fill the gap.
        try:
            retrieved = datetime.fromisoformat(candidate["retrieved_at"])
            time_verified = retrieved.tzinfo is not None and retrieved.utcoffset() is not None
        except (TypeError, ValueError, KeyError):
            time_verified = False
        if not time_verified or retrieved > cutoff:
            diagnostic["reason_code"] = "MINUTE_OBSERVATION_AFTER_CUTOFF" if time_verified else "MINUTE_OBSERVATION_TIME_UNVERIFIED"
            failure = diagnostic["reason_code"]
            continue
        if chosen is None:
            chosen = candidate
        if registry is None:
            failure = diagnostic["reason_code"] = "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED"
            continue
        try:
            payload, capability = resolve(candidate, _MINUTE_FIELDS)
            rows = payload["fields"]
            def window_records(row):
                return [record for record in row["records"]
                        if begin <= datetime.fromisoformat(record["timestamp"]) <= finish]
            rows = [row if row["status"] != "AVAILABLE" or window_records(row) else {
                **row, "status": "NOT_READY", "reason_code": "MINUTE_FIELD_OUTSIDE_DISCOVERY_WINDOW", "records": [],
            } for row in rows]
            if candidate is chosen:
                field_rows = rows
            approved = tuple(row["field"] for row in rows if row["status"] == "AVAILABLE" and window_records(row))
            if capability is None or not approved:
                diagnostic["reason_code"] = "MINUTE_MODEL_INPUT_NOT_AUTHORIZED"
                continue
            # Keep the original per-field authority binding, but only freeze the
            # fields actually admitted. Unknown amount/volume never become zero.
            narrowed, capability = resolve(candidate, approved)
            if capability is None or any(row["status"] != "AVAILABLE" or not window_records(row) for row in narrowed["fields"]):
                failure = diagnostic["reason_code"] = "SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED"
                continue
            chosen, field_rows = candidate, rows
            source_value = {"domain": "MINUTE_MARKET", "period": "1m", "provider_id": "IFIND",
                            "observation_id": candidate["observation_id"], "content_digest": candidate["content_digest"],
                            "requested_start": candidate["requested_start"], "requested_end": candidate["requested_end"],
                            "retrieved_at": candidate["retrieved_at"], "knowledge_cutoff": cutoff.isoformat(),
                            "fields": [deepcopy(row) | {"records": deepcopy(window_records(row))}
                                       for row in narrowed["fields"]]}
            material = (capability, deepcopy(narrowed))
            diagnostic["status"] = "AVAILABLE"
            if len(scope["candidates"]) > 1:
                reasons.append("NEWER_MINUTE_CANDIDATE_NOT_ADMITTED")
            break
        except SnapshotModelInputError as exc:
            failure = diagnostic["reason_code"] = exc.code
        current()
    if chosen is not None:
        metadata.update({key: chosen[key] for key in ("observation_id", "content_digest", "requested_start", "requested_end")})
        metadata["observed_at"] = chosen["retrieved_at"]
    admitted = {row["field"] for row in source_value["fields"]} if source_value else set()
    by_field = {row["field"]: row for row in field_rows}
    gap = failure or ("MINUTE_MODEL_INPUT_NOT_AUTHORIZED" if candidates else "MINUTE_OBSERVATION_NOT_FOUND_IN_BOUNDED_WINDOW")
    metadata["field_status"] = [{"field": name, "status": "AVAILABLE" if name in admitted else "NOT_QUALIFIED",
        "limitations": [] if name in admitted else [by_field.get(name, {}).get("reason_code") or gap]} for name in _MINUTE_FIELDS]
    missing = list(dict.fromkeys(reason for row in metadata["field_status"] for reason in row["limitations"]))
    reasons.extend(missing)
    if source_value and missing:
        reasons.append("PARTIAL_FIELD_COVERAGE")
    status = "AVAILABLE" if source_value else "NOT_QUALIFIED" if chosen else "UNAVAILABLE" if failure else "NOT_PROVIDED"
    entry = {"evidence_ref": "saved-minute-analysis:" + digest({"account_id": account_id,
        "configuration_digest": configuration_digest, "instrument_id": instrument_id, "cutoff": cutoff.isoformat(),
        "start": begin.isoformat(), "observation_id": metadata.get("observation_id"), "value": source_value}),
        "kind": "MARKET", "instrument_id": instrument_id, "status": status, "value": source_value,
        "model_input_authorized": source_value is not None, "limitations": list(dict.fromkeys(reasons))}
    current()
    return entry, metadata, material, scope
