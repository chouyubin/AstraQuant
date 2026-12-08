"""Trusted synthetic application wiring for snapshot, research and Paper flows.

This module creates no account, budget, policy, calendar, secret, or live-trading
capability.  Those objects are constructed by trusted UI/runtime code and are
injected explicitly.  ``ShadowResearchRuntime`` deliberately has no ledger or
coordinator reference.
"""

from __future__ import annotations
from contextlib import ExitStack, contextmanager, nullcontext

from dataclasses import dataclass, fields, is_dataclass, replace
from datetime import date, datetime, time, timedelta
from decimal import Context, Decimal, ROUND_FLOOR, localcontext
from enum import Enum
from functools import wraps
import hashlib
import json
from pathlib import Path
import re
from threading import Lock, get_ident, local
from time import monotonic
from typing import Callable, Mapping, Sequence

from aq_next.data.snapshots import (
    Snapshot,
    SnapshotStatus,
    SnapshotStore,
    SourceOrigin,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import (
    ClockReading,
    PAPER_PARTIAL_FILL,
    PAPER_PHASE_ORDER_CONTRACT_ID,
    PAPER_PHASE_EVIDENCE_CONTRACT_ID,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    TERMINAL,
    LedgerError,
    PaperLedgerStore,
    SHANGHAI,
    anchor_state,
    canonical,
    canonical_instrument_identity,
    partial_fill_capability,
    phase_continuous_source_capability,
    _phase_manifest_row,
    simulation_closeout_capability,
    simulation_closeout_settle_by,
    instant,
)
from aq_next.providers.budgeted import BudgetedModelClient, ModelCompletion
from aq_next.research.decision_pipeline import (
    ResearchFailure,
    ResearchIntent,
    ResearchTask,
    compact_research_response_format,
    research_intent_payload,
    research_task_payload,
    research,
    research_response_format,
)
from aq_next.research.team import (
    MODEL as TEAM_MODEL_KIND,
    TEAM_UNSUPPORTED_MODE,
    ResearchTeamError,
)


# Keep the model context bounded independently of the immutable snapshot. A
# free-market daily history can contain more rows than the local model's
# fixed input budget; the stored snapshot remains complete while the model
# receives the most recent, causally available observations.
_MODEL_PRICE_ROW_LIMIT = 10
_PRESET_ACTIVATION_BINDING_SCHEMA = "AQN-PAPER-PRESET-TASK-BINDING/1"
_PRESET_ACTIVATION_SWITCH_BINDING_SCHEMA = "AQN-PAPER-PRESET-TASK-BINDING/2"
_APPROVED_STRATEGY_SWITCH_SCHEMA = "AQN-PAPER-APPROVED-STRATEGY-SWITCH/1"
_SHA256_LOWER = re.compile(r"^[0-9a-f]{64}$")


_LOCAL_NEWS_TEXT_CHARS = 1200


def _project_news_for_local_model(value: dict) -> dict:
    """Copy a news resolution without embedding complete filing text.

    Qualification stores the full extracted text inside the personal
    observation JSON.  That copy is what the role prompt serializes.  The
    snapshot keeps the original; this projection only shortens the model copy.
    """
    import copy
    import json

    projected = copy.deepcopy(value)
    resolution = projected.get("resolution")
    if not isinstance(resolution, dict):
        return projected
    raw = resolution.get("personal_observation_json")
    if not isinstance(raw, str):
        return projected
    try:
        observation = json.loads(raw)
    except json.JSONDecodeError:
        return projected
    documents = observation.get("document_observations") if isinstance(observation, dict) else None
    batches = documents.get("observations") if isinstance(documents, dict) else None
    changed = False
    if isinstance(batches, list):
        for batch in batches:
            rows = batch.get("documents") if isinstance(batch, dict) else None
            if not isinstance(rows, list):
                continue
            for row in rows:
                text = row.get("body_text") if isinstance(row, dict) else None
                if not isinstance(text, str) or len(text) <= _LOCAL_NEWS_TEXT_CHARS:
                    continue
                row["body_text"] = text[:_LOCAL_NEWS_TEXT_CHARS]
                row["body_text_projection"] = "OPENING_ONLY_FULL_TEXT_REMAINS_IN_SNAPSHOT"
                changed = True
    if changed:
        resolution["personal_observation_json"] = json.dumps(
            observation, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        )
        resolution["personal_observation_projection"] = "OPENING_ONLY_FULL_TEXT_REMAINS_IN_SNAPSHOT"
    return projected



class ApplicationRuntimeError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


def _require_complete_team_analysis(team_result, task) -> None:
    """Keep a persisted limited analysis outside executable result issuance."""
    run = team_result.run_record
    if run.status != "LIMITED_ANALYSIS":
        return
    error = ApplicationRuntimeError(
        "TEAM_RESEARCH_LIMITED_ANALYSIS",
        "the saved team analysis has missing evidence and grants no trading decision",
    )
    error.team_run_id = run.run_id
    error.limitations = tuple(run.limitations)
    error.instrument_ids = tuple(task.instrument_ids)
    suggestion = getattr(team_result, "next_research", None)
    error.next_research = dict(suggestion) if isinstance(suggestion, Mapping) else None
    raise error


def _switch_retained_order_reason(error, before, after) -> str | None:
    """Recognize only an original cancellation refusal for unchanged terms."""
    cause = error.__cause__ if isinstance(error, ApplicationRuntimeError) else error
    if (not isinstance(cause, LedgerError)
            or (isinstance(error, ApplicationRuntimeError)
                and error.code != "CANCEL_ORDER_REJECTED")
            or cause.code not in {
                "CANCELLATION_NOT_ACCEPTED_IN_AUCTION", "CANCELLATION_WINDOW_CLOSED",
            }
            or type(before) is not dict or type(after) is not dict
            or type(before.get("terms")) is not dict
            or after.get("terms") != before["terms"]
            or after.get("state") not in {
                "ACCEPTED", "PARTIALLY_FILLED", "AWAITING_EVIDENCE", "UNRESOLVED",
            }):
        return None
    return cause.code


def _complete_research_scope(instrument_ids, evidence, evidence_refs):
    """Choose the complete scope before issuance using the team's own checks."""
    from aq_next.data.equity_disclosures import RUNTIME_NEWS_RESOLUTION_SCHEMA
    from aq_next.research.team import required_evidence_unavailable

    entries = evidence["entries"]
    news = [entry for entry in entries
            if entry.get("kind") == "NEWS_ANNOUNCEMENT"
            and entry.get("value", {}).get("schema_id") == RUNTIME_NEWS_RESOLUTION_SCHEMA]
    if not news:  # Legacy and controlled factories retain their original task.
        return instrument_ids, evidence, evidence_refs, ()
    by_instrument = {entry["instrument_id"]: entry for entry in news}
    if len(news) != len(instrument_ids) or set(by_instrument) != set(instrument_ids):
        raise ApplicationRuntimeError("PAPER_NEWS_NOT_READY", "DISCLOSURE_RESOLUTION_SCOPE_INVALID")
    unavailable = required_evidence_unavailable(
        evidence, instrument_ids, evidence["knowledge_cutoff"],
    )
    omitted = {row["instrument_id"] for row in unavailable}
    selected = tuple(instrument for instrument in instrument_ids if instrument not in omitted)
    if not selected or selected == instrument_ids:
        # An entirely missing scope is saved as limited analysis by TeamRunner.
        return instrument_ids, evidence, evidence_refs, ()
    scoped_entries = [entry for entry in entries if entry.get("instrument_id") in selected]
    selected_refs = {entry["evidence_ref"] for entry in scoped_entries}
    return (selected, {**evidence, "entries": scoped_entries},
            tuple(ref for ref in evidence_refs if ref in selected_refs),
            tuple(dict(row) for row in unavailable))


def _receipt_in_initial_session_state(receipt, expected_version, metadata) -> bool:
    """Classify an already reconciled receipt beneath the verified base anchor."""
    version = receipt.get("version") if type(receipt) is dict else None
    initial = metadata.get("initial_ledger_version")
    return (type(expected_version) is int and expected_version >= 0
            and type(version) is int and version == expected_version + 1
            and type(initial) is int and version <= initial)


@dataclass(frozen=True)
class ResearchProvenance:
    snapshot_ref: str
    snapshot_content_hash: str
    data_origin: str
    model_origin: str
    model_location: str
    provider_id: str
    model: str
    model_real_ai_verified: bool
    evidence_hash: str
    evidence_refs: tuple[str, ...]


@dataclass(frozen=True)
class RuntimeResearchResult:
    result_id: str
    mode: str
    task: ResearchTask
    intents: tuple[ResearchIntent, ...]
    provenance: ResearchProvenance
    acceptable_for_paper: bool
    ledger_version: int | None
    research_completed_at: str | None = None
    # Conditional D2 @2 team references.  These remain absent from every
    # legacy payload when their value is None.
    team_run_id: str | None = None
    team_binding_hash: str | None = None
    preset_activation_binding: dict[str, Any] | None = None
    # Omitted securities are analysis limitations, never implicit HOLD intents.
    # Empty values remain absent from legacy payloads and their fingerprints.
    scope_limitations: tuple[dict[str, str], ...] = ()

    def intent_for(self, instrument_id: str) -> ResearchIntent:
        matches = [item for item in self.intents if item.instrument_id == instrument_id]
        if len(matches) != 1:
            raise ApplicationRuntimeError("INTENT_NOT_FOUND", "research result has no unique intent for instrument")
        return matches[0]


@dataclass(frozen=True)
class _DailyResearchScopeHolder:
    """Immutable thread-local selection used only by one Runtime read."""

    policy: object
    trading_days: tuple[str, ...]
    calendar_id: str
    task_id: str
    root_configuration_digest: str
    daily_scope_task: object = None
    selected_context: object = None
    activation_binding: object = None
    configuration_canonical_json: str | None = None
    runtime_capability: object = None
    qualification_owner: object = None
    qualification_generation: int | None = None
    personal_execution_capability: object = None


@dataclass(frozen=True)
class _AutomaticPhaseIntentScope:
    """Original in-process inputs; valid only during one submit call."""
    runtime: object
    coordinator: object
    ledger: object
    snapshot_store: object
    profile_lease: object
    clock_owner: object
    risk_owner: object
    result: RuntimeResearchResult
    intent: ResearchIntent
    snapshot_binding: dict
    snapshot_fingerprint: str
    result_fingerprint: str
    policy: object
    policy_digest: str | None
    calendar: object
    target_date: str
    policy_id: str
    calendar_id: str
    account_id: str
    expected_version: int
    command_key: str
    material_digest: str


def _automatic_phase_intent_material(scope) -> dict:
    return {
        "schema_id": "AQN-PAPER-AUTOMATIC-INTENT-BINDING/1",
        "task": research_task_payload(scope.result.task),
        "result": research_result_payload(scope.result),
        "intent": research_intent_payload(scope.intent),
        "snapshot_binding": scope.snapshot_binding,
        "target_date": scope.target_date,
        "policy_id": scope.policy_id,
        "calendar_id": scope.calendar_id,
        "account_id": scope.account_id,
        "expected_ledger_version": scope.expected_version,
        "execution_policy_digest": scope.policy_digest,
        "calendar_digest": _fingerprint(scope.calendar),
    }


def _instant(value: datetime | str, field: str) -> datetime:
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ApplicationRuntimeError("TIME_INVALID", f"{field} must be an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ApplicationRuntimeError("TIME_INVALID", f"{field} must include a timezone")
    return parsed


def _inside(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


def _decimal_text(value: Decimal) -> str:
    return format(value, "f")


def _canonical_value(value):
    if isinstance(value, RuntimeResearchResult):
        result = {
            field.name: _canonical_value(getattr(value, field.name))
            for field in fields(value)
        }
        if value.team_run_id is None:
            result.pop("team_run_id")
        if value.team_binding_hash is None:
            result.pop("team_binding_hash")
        if not value.scope_limitations:
            result.pop("scope_limitations", None)
        return result
    if isinstance(value, ResearchTask):
        return {key: _canonical_value(item) for key, item in research_task_payload(value).items()}
    if isinstance(value, ResearchIntent):
        return {key: _canonical_value(item) for key, item in research_intent_payload(value).items()}
    if is_dataclass(value):
        return {field.name: _canonical_value(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Decimal):
        return _decimal_text(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value.resolve())
    if isinstance(value, dict):
        return {str(key): _canonical_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_canonical_value(item) for item in value]
    return value


def research_result_payload(result) -> dict:
    """Version-aware result dictionary shared by persistence and read models."""
    value = _canonical_value(result)
    if not isinstance(value, dict):
        raise ApplicationRuntimeError("PAPER_RESEARCH_RESULT_INVALID", "result must be a dataclass value")
    if result.preset_activation_binding is None:
        value.pop("preset_activation_binding", None)
    if not result.scope_limitations:
        value.pop("scope_limitations", None)
    return value


def _fingerprint(value) -> str:
    encoded = json.dumps(
        _canonical_value(value), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _financial_provenance_value(report) -> dict:
    source = dict(report.provenance)
    if source.get("schema") in {"AQN-FINANCIAL-PROVENANCE/2", "AQN-FINANCIAL-PROVENANCE/3"}:
        source["field_sources"] = {name: dict(metadata) for name, metadata in source["field_sources"]}
    if source.get("schema") == "AQN-FINANCIAL-PROVENANCE/3":
        source["unverified_units"] = dict(source["unverified_units"])
    return source


def _anchor_digest(ledger_state) -> str:
    """Fingerprint the persisted ledger subset for the session anchor.

    ``snapshot()`` returns a derived view whose extra keys vanish once the
    durability proof completes; hashing that view made every status read fail
    after a successful fill.  See ``ledger.anchor_state``.
    """
    return _fingerprint(anchor_state(ledger_state))


def _anchor_matches(ledger_state, expected_version, expected_hash) -> bool:
    """Compare a ledger state against a recorded session anchor.

    New anchors are recorded over the persisted subset, but a profile written
    before that change still carries an anchor hashed from the raw snapshot
    (which includes the transient durability keys).  Accepting both forms keeps
    those accounts recoverable without weakening rollback detection: a genuine
    rollback changes the version or a persisted field, so it fails both forms.
    """
    if ledger_state["version"] != expected_version:
        return False
    return expected_hash in {_anchor_digest(ledger_state), _fingerprint(ledger_state)}


def _expiration_receipt_matches_current_order(ledger_state, order_id, receipt) -> bool:
    """Validate an expiration against the order's durable terms and progress.

    ``EXPIRED_PARTIAL`` is valid only when the immutable order terms and the
    policy manifest bound at acceptance both opt into the v6 partial contract.
    The current policy object is deliberately irrelevant during recovery: a
    preset may have changed since the order was accepted.
    """
    if (
        type(ledger_state) is not dict
        or type(receipt) is not dict
        or set(receipt) != {"order_id", "state", "result", "version"}
    ):
        return False
    orders = ledger_state.get("orders")
    order = orders.get(order_id) if type(orders) is dict else None
    if (
        type(order_id) is not str
        or type(order) is not dict
        or receipt.get("order_id") != order_id
        or receipt.get("state") != order.get("state")
        or type(receipt.get("version")) is not int
        or receipt.get("result") != order.get("result")
    ):
        return False
    state = order.get("state")
    if state not in {"EXPIRED_UNFILLED", "EXPIRED_PARTIAL"}:
        return False
    terms = order.get("terms")
    if type(terms) is not dict:
        return False
    result = order.get("result")
    if (
        type(result) is not dict
        or set(result) != {"reason", "expired_at", "settle_by", "simulation_closeout_policy_id"}
        or result.get("reason") != "SIMULATED_COMMIT_DEADLINE_EXPIRED"
        or result.get("settle_by") != terms.get("settle_by")
        or result.get("simulation_closeout_policy_id")
        != terms.get("simulation_closeout_policy_id")
    ):
        return False

    progress = order.get("fill_progress")
    quantity = terms.get("quantity")
    fill_policy_id = terms.get("fill_policy_id")
    if type(quantity) is not int or quantity <= 0:
        return False
    if fill_policy_id is None:
        if progress is not None or state != "EXPIRED_UNFILLED":
            return False
        return True
    if (
        fill_policy_id != PAPER_PARTIAL_FILL
        or terms.get("simulation_closeout_policy_id")
        != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        or type(progress) is not dict
    ):
        return False

    policy_id = terms.get("policy_id")
    bindings = ledger_state.get("policy_bindings")
    raw_manifest = bindings.get(policy_id) if type(bindings) is dict else None
    if type(policy_id) is not str or type(raw_manifest) is not str:
        return False
    try:
        manifest = json.loads(raw_manifest)
        partial = partial_fill_capability(manifest)
        closeout = simulation_closeout_capability(manifest)
        manifest_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
    except (TypeError, ValueError, LedgerError, UnicodeError):
        return False
    if (
        type(manifest) is not dict
        or manifest.get("policy_id") != policy_id
        or order.get("execution_policy_digest") != manifest_digest
        or partial is None
        or partial.get("policy_id") != fill_policy_id
        or closeout is None
        or closeout.get("policy_id") != terms.get("simulation_closeout_policy_id")
        or terms.get("reference_interval_seconds")
        != closeout.get("reference_interval_seconds")
    ):
        return False
    try:
        deadline = instant(terms.get("settle_by"))
        expected_deadline = simulation_closeout_settle_by(
            manifest, order.get("freeze_at"),
        )
        if (
            expected_deadline is None
            or deadline != expected_deadline
            or instant(result.get("expired_at")) < deadline
        ):
            return False
    except (KeyError, TypeError, ValueError, LedgerError):
        return False

    filled = progress.get("filled_quantity")
    remaining = progress.get("remaining_quantity")
    cancelled = progress.get("cancelled_quantity")
    if any(type(value) is not int or value < 0 for value in (filled, remaining, cancelled)):
        return False
    if filled + remaining + cancelled != quantity or remaining != 0 or cancelled != quantity - filled:
        return False
    if state == "EXPIRED_PARTIAL":
        return filled > 0
    return filled == 0


def _research_result_unsigned(result: RuntimeResearchResult) -> dict:
    payload = {
        "mode": result.mode,
        "task": result.task,
        "intents": result.intents,
        "provenance": result.provenance,
        "acceptable_for_paper": result.acceptable_for_paper,
        "ledger_version": result.ledger_version,
    }
    if result.research_completed_at is not None:
        payload["research_completed_at"] = result.research_completed_at
    if result.preset_activation_binding is not None:
        payload["preset_activation_binding"] = result.preset_activation_binding
    if result.scope_limitations:
        payload["scope_limitations"] = result.scope_limitations
    if result.team_run_id is not None or result.team_binding_hash is not None:
        from aq_next.research.team_runtime import expected_team_run_id
        if (result.team_run_id is None or result.team_binding_hash is None
                or getattr(result.task, "decision_schema_version", 1) != 2
                or result.team_run_id != expected_team_run_id(result.task)
                or re.fullmatch(r"[0-9a-f]{64}", result.team_binding_hash) is None):
            raise ApplicationRuntimeError("TEAM_RUNTIME_RESULT_BINDING_INVALID", "team references must be paired on a v2 task")
        payload["team_run_id"] = result.team_run_id
        payload["team_binding_hash"] = result.team_binding_hash
    return payload


def _research_result_fingerprint(result: RuntimeResearchResult) -> str:
    payload = _canonical_value(result)
    if result.research_completed_at is None:
        payload.pop("research_completed_at")
    if result.preset_activation_binding is None:
        payload.pop("preset_activation_binding", None)
    if not result.scope_limitations:
        payload.pop("scope_limitations", None)
    return _fingerprint(payload)


def _validate_preset_activation_binding(value: Any, *, task_key: str) -> dict[str, Any]:
    base_fields = {
        "schema_id", "activation_command_key", "activation_task_key", "task_key",
        "schedule_id", "manifest_version", "scheduled_for", "preset_ref",
        "preset_digest", "configuration_digest", "qualification_report_digest",
        "request_digest", "activation_generation",
    }
    has_strategy_switch = isinstance(value, Mapping) and "strategy_switch" in value
    fields = base_fields | ({"strategy_switch"} if has_strategy_switch else set())
    if not isinstance(value, Mapping) or set(value) != fields:
        raise ApplicationRuntimeError(
            "PAPER_PRESET_ACTIVATION_BINDING_INVALID",
            "the Scheduler activation binding has an invalid field set",
        )
    ref = value.get("preset_ref")
    expected_schema = (
        _PRESET_ACTIVATION_SWITCH_BINDING_SCHEMA
        if has_strategy_switch else _PRESET_ACTIVATION_BINDING_SCHEMA
    )
    if (value.get("schema_id") != expected_schema
            or value.get("task_key") != task_key
            or type(value.get("activation_command_key")) is not str
            or not 1 <= len(value["activation_command_key"]) <= 256
            or any(ord(ch) < 0x20 for ch in value["activation_command_key"])
            or type(value.get("activation_task_key")) is not str
            or not value["activation_task_key"] or len(value["activation_task_key"]) > 256
            or type(value.get("schedule_id")) is not str or not value["schedule_id"]
            or type(value.get("manifest_version")) is not int or value["manifest_version"] < 1
            or type(value.get("scheduled_for")) is not str
            or type(value.get("activation_generation")) is not int
            or value["activation_generation"] < 1
            or not isinstance(ref, Mapping) or set(ref) != {"preset_id", "version"}
            or type(ref.get("preset_id")) is not str or not ref["preset_id"]
            or type(ref.get("version")) is not int or ref["version"] < 1
            or any(type(value.get(name)) is not str or not _SHA256_LOWER.fullmatch(value[name])
                   for name in ("preset_digest", "configuration_digest",
                                "qualification_report_digest", "request_digest"))):
        raise ApplicationRuntimeError(
            "PAPER_PRESET_ACTIVATION_BINDING_INVALID",
            "the Scheduler activation binding does not match its task",
        )
    if has_strategy_switch:
        switch = value.get("strategy_switch")
        switch_fields = {
            "schema_id", "strategy_version", "strategy_digest",
            "expected_ledger_version", "old_order_snapshot_digest",
            "old_order_disposition",
        }
        if (
            not isinstance(switch, Mapping)
            or set(switch) != switch_fields
            or switch.get("schema_id") != _APPROVED_STRATEGY_SWITCH_SCHEMA
            or type(switch.get("strategy_version")) is not str
            or not switch["strategy_version"]
            or len(switch["strategy_version"]) > 128
            or any(ord(char) < 0x20 for char in switch["strategy_version"])
            or type(switch.get("expected_ledger_version")) is not int
            or switch["expected_ledger_version"] < 0
            or switch.get("old_order_disposition") not in {
                "KEEP_OLD_ORDERS", "CANCEL_PENDING_OLD_ORDERS",
            }
            or any(
                type(switch.get(name)) is not str
                or not _SHA256_LOWER.fullmatch(switch[name])
                for name in ("strategy_digest", "old_order_snapshot_digest")
            )
        ):
            raise ApplicationRuntimeError(
                "PAPER_PRESET_ACTIVATION_BINDING_INVALID",
                "the Scheduler strategy-switch binding is invalid",
            )
    try:
        scheduled = datetime.fromisoformat(value["scheduled_for"])
    except ValueError as exc:
        raise ApplicationRuntimeError(
            "PAPER_PRESET_ACTIVATION_BINDING_INVALID",
            "the Scheduler activation slot is invalid",
        ) from exc
    if scheduled.tzinfo is None or scheduled.utcoffset() is None:
        raise ApplicationRuntimeError(
            "PAPER_PRESET_ACTIVATION_BINDING_INVALID",
            "the Scheduler activation slot must be timezone aware",
        )
    normalized = {**dict(value), "preset_ref": dict(ref)}
    if has_strategy_switch:
        normalized["strategy_switch"] = dict(value["strategy_switch"])
    return normalized


def _research_causality_kwargs(result: RuntimeResearchResult, binding: dict) -> dict:
    if result.research_completed_at is None:
        return {}
    return {
        "decision_at": result.research_completed_at,
        "knowledge_cutoff": binding["snapshot_cutoff"],
    }


def _split_acceptance_receipt(receipt: object, intent: ResearchIntent) -> tuple[dict, dict | None]:
    """Separate coordinator-only sizing from the exact durable Ledger receipt."""
    if type(receipt) is not dict:
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "receipt must be a dictionary")
    version = getattr(intent, "decision_schema_version", 1)
    if version == 1:
        if "sizing" in receipt:
            raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "legacy receipt cannot carry sizing")
        return receipt, None
    if version != 2:
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "decision schema is unsupported")
    if receipt.get("state") == "HOLD":
        if (
            set(receipt) != {"state", "reason", "orders_created"}
            or type(receipt.get("reason")) is not str
            or type(receipt.get("orders_created")) is not int
            or receipt["orders_created"] != 0
        ):
            raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 HOLD receipt is invalid")
        return receipt, None
    sizing = receipt.get("sizing")
    if type(sizing) is not dict:
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 receipt sizing is missing")
    common = {
        "target_weight_bps", "instrument_id", "held_quantity", "pending_same_side_quantity",
        "pending_opposite_side_quantity", "desired_delta", "planned_quantity", "clipping_reason",
    }
    computed = {"net_equity", "target_value", "target_shares", "valuation_digest"}
    fields = set(sizing)
    if frozenset(fields) not in {frozenset(common), frozenset(common | computed)}:
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 sizing fields are invalid")
    intent_bps = getattr(intent, "target_weight_bps", None)
    if (
        sizing.get("target_weight_bps") != intent_bps
        or type(sizing.get("target_weight_bps")) is not int
        or sizing.get("instrument_id") != intent.instrument_id
        or any(type(sizing.get(name)) is not int or sizing[name] < 0 for name in (
            "held_quantity", "pending_same_side_quantity", "pending_opposite_side_quantity",
            "desired_delta", "planned_quantity",
        ))
        or sizing.get("clipping_reason") is not None
        and (type(sizing.get("clipping_reason")) is not str or not sizing["clipping_reason"])
    ):
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 sizing values are invalid")
    if fields == common | computed and (
        any(type(sizing.get(name)) is not str or not sizing[name] for name in (
            "net_equity", "target_value", "valuation_digest",
        ))
        or type(sizing.get("target_shares")) is not int
        or sizing["target_shares"] < 0
        or len(sizing["valuation_digest"]) != 64
    ):
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 computed sizing is invalid")
    raw = {key: value for key, value in receipt.items() if key != "sizing"}
    if receipt.get("state") == "NO_ORDER":
        if (
            set(raw) != {"state", "reason", "orders_created"}
            or type(raw.get("orders_created")) is not int
            or raw.get("orders_created") != 0
            or type(raw.get("reason")) is not str or not raw["reason"]
        ):
            raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 no-order receipt is invalid")
    elif receipt.get("state") == "ACCEPTED":
        if type(raw.get("order_id")) is not str or not raw["order_id"] or type(raw.get("version")) is not int:
            raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 accepted receipt is invalid")
        if fields != common | computed or sizing.get("planned_quantity", 0) <= 0:
            raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 accepted sizing is incomplete")
    else:
        raise ApplicationRuntimeError("PAPER_ACCEPTANCE_RECEIPT_INVALID", "v2 state is unsupported")
    return raw, sizing


_SINGLE_LEDGER_COMMANDS = frozenset({
    "accept_intent", "submit_manual_order", "confirm_manual_order_preview", "cancel_order", "replace_order",
    "_order_lifecycle_command", "confirm", "expire_unfilled", "pause", "stop", "resume", "record_round_attribution",
    "confirm_phase", "confirm_phase_order_v2", "confirm_phase_terminal_order_v2",
})


def _check_restore_marker_absent(
    profile_root, profile_lease, *, allow_pending_cancel=False,
) -> None:
    """Require the exact active lease and a clear restore marker."""
    from aq_next.persistence.profile_lease import ProfileLease

    if type(profile_lease) is not ProfileLease:
        raise ApplicationRuntimeError(
            "PROFILE_RESTORE_MARKER_INVALID",
            "restore marker checks require the original profile lease",
        )
    try:
        profile_lease.assert_owner()
        root = Path(profile_root).resolve(strict=True)
        leased_root = profile_lease.profile_root.resolve(strict=True)
        if root != leased_root:
            raise ApplicationRuntimeError(
                "PROFILE_RESTORE_MARKER_INVALID",
                "restore marker root does not match the active profile lease",
            )
        from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker

        marker_status = verify_restore_pending_marker(root)
    except ApplicationRuntimeError:
        raise
    except Exception as exc:
        raise ApplicationRuntimeError(
            "PROFILE_RESTORE_MARKER_INVALID",
            "restore marker could not be checked under the active profile lease",
        ) from exc
    if marker_status == "PENDING":
        if allow_pending_cancel:
            return
        raise ApplicationRuntimeError("PROFILE_RESTORE_PENDING", "profile restore is not adopted")
    if marker_status != "ABSENT":
        raise ApplicationRuntimeError(
            "PROFILE_RESTORE_MARKER_INVALID",
            "restore marker state is invalid or unavailable",
        )


def _paper_operation(method):
    @wraps(method)
    def guarded(self, *args, **kwargs):
        if ((getattr(self, "_pending_lifecycle_recovery_repairs", ())
             or getattr(self, "_pending_attribution_recovery_repairs", ()))
                and method.__name__ in {
                    "research_snapshot", "accept_intent", "submit_manual_order",
                    "replay_manual_order", "confirm_manual_order_preview",
                    "cancel_order", "replace_order", "_order_lifecycle_command",
                    "confirm", "confirm_phase", "confirm_phase_order_v2", "confirm_phase_terminal_order_v2", "expire_unfilled", "close_available",
                    "prepare_close_available_replay", "pause", "stop", "resume",
                    "bind_execution_policy",
                }):
            raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_REPAIR_REQUIRED",
                                          "verified lifecycle recovery awaits host preflight")
        store = getattr(self, "_session_store", None)
        if store is None:
            return method(self, *args, **kwargs)
        with store.operation_guard():
            coordinator = getattr(self, "_coordinator", None)
            scope = (coordinator.command_completion_scope()
                     if method.__name__ in _SINGLE_LEDGER_COMMANDS
                     and isinstance(coordinator, _LeaseFencedCoordinator) else nullcontext())
            with scope:
                result = method(self, *args, **kwargs)
            if method.__name__ in {
                "confirm", "confirm_phase", "confirm_phase_order_v2", "confirm_phase_terminal_order_v2",
            }:
                # The financial command and its Session handle have completed.
                # Knowledge failure must never turn this receipt into a retry
                # of the trade. Recovery reads the same durable facts again.
                self._sync_research_feedback()
            return result
    return guarded


_PRECOMMIT_IDENTITY_PROOF_TOKEN = object()
_MISSING_PRECOMMIT_IDENTITY = object()


class _PrecommitIdentityProof:
    """One coordinator-issued identity recheck inside its real Ledger transaction."""

    __slots__ = (
        "_active", "_coordinator", "_runtime", "_application", "_ledger",
        "_session_store", "_profile_lease", "_lease_nonce", "_capability",
        "_thread_id", "_transaction_nonce", "_fault_hook", "_stage",
        "_profile_id", "_configuration_digest", "_configuration_content_digest",
        "_assembly_content_digest", "_assembly_content_digest_value",
        "_account_id", "_policy_id", "_policy_digest",
        "_session_metadata_digest", "_ledger_context_token",
        "_ledger_transaction_context_token", "_transaction_connection_id",
        "_commit_scope_count", "_sqlite_scope_count",
        "_sqlite_target_stack",
    )

    def __init__(self, *, _token, **values):
        if _token is not _PRECOMMIT_IDENTITY_PROOF_TOKEN:
            raise TypeError("PRECOMMIT_IDENTITY_PROOF_PRIVATE")
        required = set(self.__slots__) - {"_active"}
        if set(values) != required:
            raise TypeError("PRECOMMIT_IDENTITY_PROOF_FIELDS_INVALID")
        for name, value in values.items():
            object.__setattr__(self, name, value)
        object.__setattr__(self, "_active", True)

    def __setattr__(self, _name, _value):
        raise TypeError("PRECOMMIT_IDENTITY_PROOF_IMMUTABLE")

    def _invalidate(self):
        object.__setattr__(self, "_active", False)


class _LeaseFencedCoordinator:
    """Fence a dependency call against a lease invalidated by a callback."""

    def __init__(self, coordinator, session_store):
        self._coordinator = coordinator
        self._session_store = session_store
        self.ledger = coordinator.ledger
        self.jobs_path = coordinator.jobs_path
        self._command_local = local()

    @contextmanager
    def command_completion_scope(self):
        """Keep a successful commit fence through this command's session handle.

        Merely entering the operation does not acquire the mutex: planning,
        RAW valuation and quotes still run before the existing commit guard.
        CLOSE_AVAILABLE uses each child's scope, never a scope over the batch.
        """
        previous = getattr(self._command_local, "completion", None)
        with ExitStack() as completion:
            self._command_local.completion = completion
            try:
                yield
            finally:
                self._command_local.completion = previous

    @contextmanager
    def _commit_guard(self, *, retain_for_completion):
        with ExitStack() as committing:
            committing.enter_context(self._session_store.coordinator_commit_guard())
            yield
            completion = getattr(self._command_local, "completion", None)
            if retain_for_completion and completion is not None:
                # Only a successful exit transfers ownership. A failed Ledger
                # attempt releases here before a VERSION_CONFLICT replan or I/O.
                completion.callback(committing.pop_all().close)

    def _assert_restore_marker_absent(self, *, allow_pending_cancel=False):
        _check_restore_marker_absent(
            self._session_store.profile_dir,
            self._session_store._profile_lease,
            allow_pending_cancel=allow_pending_cancel,
        )

    def _safe15_precommit_identity_baseline(self):
        """Strictly verify the current personal owner before a ledger write."""
        from aq_next.paper_application import PaperApplication

        raw = self._coordinator
        risk_gate = getattr(raw, "risk_gate", None)
        identity_provider = getattr(risk_gate, "_safety_identity_provider", None)
        runtime_ref = getattr(risk_gate, "_automatic_intent_runtime_ref", None)
        runtime = runtime_ref() if callable(runtime_ref) else None
        application = getattr(identity_provider, "__self__", None)
        if (type(application) is not PaperApplication
                or getattr(identity_provider, "__func__", None) is not PaperApplication._safe15_identity
                or type(runtime) is not ApplicationRuntime
                or application._runtime is not runtime or runtime._coordinator is not self
                or runtime._ledger is not self.ledger or runtime._session_store is not self._session_store):
            return None
        capability = runtime._current_personal_task_execution()
        if capability is None:
            return None
        profile_lease = runtime.profile_lease
        if (capability.application is not application
                or application._profile_lease is not profile_lease
                or self._session_store._profile_lease is not profile_lease
                or profile_lease is None):
            raise LedgerError("SAFETY_BINDING_UNAVAILABLE")
        self._session_store.assert_lease_owner()
        identity = identity_provider()
        required = (
            "profile_id", "configuration_digest", "account_configuration_digest",
            "_configuration_content_digest", "_assembly_content_digest",
            "_assembly_content_digest_value",
        )
        if (type(identity) is not dict
                or any(type(identity.get(name)) is not str for name in required)):
            raise LedgerError("SAFETY_BINDING_UNAVAILABLE")
        thread_id = get_ident()
        if (getattr(self.ledger, "profile_lease", None) is not profile_lease
                or Path(self.ledger.path).resolve(strict=True)
                != (profile_lease.profile_root / "paper.sqlite3").resolve(strict=True)):
            raise LedgerError("SAFETY_BINDING_UNAVAILABLE")
        return {
            "application": application,
            "runtime": runtime,
            "capability": capability,
            "profile_lease": profile_lease,
            "lease_nonce": profile_lease._close_lease_nonce,
            "thread_id": thread_id,
            "commit_scope_count": profile_lease._commit_operations.get(thread_id, 0),
            "sqlite_scope_count": profile_lease._sqlite_connection_scopes.get(thread_id, 0),
            "sqlite_target_stack": tuple(getattr(
                profile_lease._sqlite_connection_target_local, "targets", (),
            )),
            "identity": identity,
        }

    def _run_precommit_identity_guard(self, baseline, *, fault_hook, guard):
        from aq_next.paper_profile import policy_binding_digest

        if baseline is None:
            guard()
            return
        if type(self.ledger) is not PaperLedgerStore:
            guard()
            return
        ledger_context = self.ledger._current_before_commit_context()
        transaction_context = self.ledger._current_transaction_identity_context()
        if (ledger_context is None or transaction_context is None
                or transaction_context[2] != "before_commit"
                or transaction_context[1] is not ledger_context[1]):
            guard()
            return
        ledger_context_token, transaction_connection = ledger_context
        transaction_context_token = transaction_context[0]
        identity = baseline["identity"]
        transaction_nonce = object()
        proof = _PrecommitIdentityProof(
            _token=_PRECOMMIT_IDENTITY_PROOF_TOKEN,
            _coordinator=self,
            _runtime=baseline["runtime"],
            _application=baseline["application"],
            _ledger=self.ledger,
            _session_store=self._session_store,
            _profile_lease=baseline["profile_lease"],
            _lease_nonce=baseline["lease_nonce"],
            _capability=baseline["capability"],
            _thread_id=get_ident(),
            _transaction_nonce=transaction_nonce,
            _fault_hook=fault_hook,
            _stage="before_commit",
            _commit_scope_count=baseline["commit_scope_count"],
            _sqlite_scope_count=baseline["sqlite_scope_count"],
            _sqlite_target_stack=baseline["sqlite_target_stack"],
            _profile_id=identity["profile_id"],
            _configuration_digest=identity["account_configuration_digest"],
            _configuration_content_digest=identity["_configuration_content_digest"],
            _assembly_content_digest=identity["_assembly_content_digest"],
            _assembly_content_digest_value=identity["_assembly_content_digest_value"],
            _account_id=baseline["application"]._spec.account_id,
            _policy_id=baseline["application"]._spec.policy.policy_id,
            _policy_digest=policy_binding_digest(baseline["application"]._spec.policy.manifest()),
            _session_metadata_digest=hashlib.sha256(
                canonical(baseline["runtime"]._session_metadata).encode("utf-8")
            ).hexdigest(),
            _ledger_context_token=ledger_context_token,
            _ledger_transaction_context_token=transaction_context_token,
            _transaction_connection_id=id(transaction_connection),
        )
        previous_proof = getattr(self._command_local, "safe15_precommit_identity_proof", _MISSING_PRECOMMIT_IDENTITY)
        previous_nonce = getattr(self._command_local, "safe15_precommit_identity_nonce", _MISSING_PRECOMMIT_IDENTITY)

        def expire_proof():
            proof._invalidate()
            if getattr(self._command_local, "safe15_precommit_identity_proof", None) is proof:
                if previous_proof is _MISSING_PRECOMMIT_IDENTITY:
                    self._command_local.__dict__.pop("safe15_precommit_identity_proof", None)
                else:
                    self._command_local.safe15_precommit_identity_proof = previous_proof
                if previous_nonce is _MISSING_PRECOMMIT_IDENTITY:
                    self._command_local.__dict__.pop("safe15_precommit_identity_nonce", None)
                else:
                    self._command_local.safe15_precommit_identity_nonce = previous_nonce

        self.ledger._register_transaction_end_callback(
            transaction_context_token, expire_proof,
        )
        self._command_local.safe15_precommit_identity_proof = proof
        self._command_local.safe15_precommit_identity_nonce = transaction_nonce
        try:
            guard()
        except BaseException:
            expire_proof()
            raise

    def _current_safe15_precommit_identity_proof(self, *, application):
        proof = getattr(self._command_local, "safe15_precommit_identity_proof", None)
        ledger_context = self.ledger._current_before_commit_context() if type(self.ledger) is PaperLedgerStore else None
        transaction_context = (
            self.ledger._current_transaction_identity_context()
            if type(self.ledger) is PaperLedgerStore else None
        )
        transaction_context_matches = (
            transaction_context is not None
            and transaction_context[0] is getattr(proof, "_ledger_transaction_context_token", None)
            and id(transaction_context[1]) == getattr(proof, "_transaction_connection_id", None)
            and transaction_context[2] in {"before_commit", "final_guard"}
        )
        stage_context_matches = (
            transaction_context is not None
            and ((transaction_context[2] == "before_commit"
                  and ledger_context is not None
                  and ledger_context[0] is getattr(proof, "_ledger_context_token", None)
                  and ledger_context[1] is transaction_context[1])
                 or (transaction_context[2] == "final_guard" and ledger_context is None))
        )
        if (type(proof) is not _PrecommitIdentityProof or proof._active is not True
                or proof._coordinator is not self or proof._application is not application
                or proof._thread_id != get_ident()
                or proof._transaction_nonce is not getattr(
                    self._command_local, "safe15_precommit_identity_nonce", None,
                )
                or proof._fault_hook is not self.ledger.fault or proof._stage != "before_commit"
                or not transaction_context_matches or not stage_context_matches
                or proof._ledger is not self.ledger
                or proof._session_store is not self._session_store
                or proof._runtime._coordinator is not self
                or proof._runtime._ledger is not self.ledger
                or proof._runtime._session_store is not self._session_store
                or proof._profile_lease is not proof._runtime.profile_lease
                or proof._profile_lease is not self._session_store._profile_lease
                or proof._profile_lease._close_lease_nonce is not proof._lease_nonce
                or proof._profile_lease._commit_operations.get(proof._thread_id, 0)
                != proof._commit_scope_count + 1
                or proof._profile_lease._sqlite_connection_scopes.get(proof._thread_id, 0)
                != proof._sqlite_scope_count + 1
                or tuple(getattr(
                    proof._profile_lease._sqlite_connection_target_local, "targets", (),
                )) != proof._sqlite_target_stack + (None,)
                or proof._runtime._current_personal_task_execution() is not proof._capability
                or proof._capability.application is not application):
            return None
        return proof

    def _session_ledger_anchor(self):
        self._session_store.assert_active()
        meta, rows = self._session_store.load()
        version = meta["initial_ledger_version"]
        digest = meta["initial_ledger_state_hash"]
        for _key, kind, body, _binding_hash, _seq in rows:
            if kind not in {"ACCEPTANCE", "CONTROL", "CONFIRMATION", "EXPIRATION", "ROUND_ATTRIBUTION"}:
                continue
            binding = body.get("binding") if type(body) is dict else None
            ledger_version = (
                binding.get("command_version")
                if kind == "ACCEPTANCE" and type(binding) is dict
                else binding.get("ledger_version") if type(binding) is dict else None
            )
            if (type(binding) is dict and type(ledger_version) is int
                    and isinstance(binding.get("ledger_state_hash"), str)):
                version, digest = ledger_version, binding["ledger_state_hash"]
        return version, digest

    def _assert_session_ledger_anchor(self):
        session_anchor = self._session_ledger_anchor()
        state = self.ledger.snapshot()
        actual = (state["version"], _anchor_digest(state))
        provisional = self._session_store.provisional_ledger_anchor()
        if provisional is not None:
            if actual != provisional:
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_LEDGER_DIVERGED",
                    "ledger state diverged from a known committed mutation",
                )
        elif not _anchor_matches(state, *session_anchor):
            raise ApplicationRuntimeError(
                "PAPER_SESSION_LEDGER_DIVERGED",
                "ledger state rolled back or diverged from session anchor",
            )
        return session_anchor, actual

    def _retain_exact_pending_manual_anchor(
        self, proof, *, expected_command_key, session_anchor, previous_provisional,
    ) -> bool:
        """Keep only the exact manual command's still-pending observer anchor.

        This is read/recovery bookkeeping after a failed durability observation,
        not an acceptance handle. The Ledger's own pending marker continues to
        reject every new command until its original recovery path completes.
        """
        if (type(self.ledger) is not PaperLedgerStore
                or previous_provisional is not None
                or proof is None
                or proof._stage != "PENDING"
                or proof._active is not False
                or proof._thread_id != get_ident()
                or proof._key != expected_command_key
                or proof._action not in {"ACCEPT", "REPLACE"}
                or proof._before_anchor != session_anchor):
            return False
        lease = self._session_store._profile_lease
        if (proof._ledger is not self.ledger
                or proof._profile_lease is not lease
                or self.ledger.profile_lease is not lease):
            return False
        observer = getattr(
            self.ledger._pending_durability_observer_local, "current", None,
        )
        accepted = observer.get("accepted_pending_receipt") if type(observer) is dict else None
        if (type(observer) is not dict
                or observer.get("ledger") is not self.ledger
                or observer.get("thread_id") != get_ident()
                or observer.get("active") is not True
                or observer.get("accepted_pending_proof") is not proof
                or proof._observer_nonce is not observer.get("nonce")
                or accepted != (
                    proof._key, proof._expected_version, proof._command_version,
                    proof._request_digest, proof._receipt_digest,
                    proof._before_anchor, proof._after_anchor,
                )):
            return False
        try:
            self._session_store.assert_lease_owner()
            receipt = self.ledger.command_receipt(
                proof._key, expected_digest=proof._request_digest,
            )
            with self.ledger._read_connection() as db:
                db.execute("BEGIN")
                persisted = self.ledger._load(db)
                pending = persisted.get("pending_commit")
                raw_command = db.execute(
                    "SELECT body,result FROM commands WHERE key=?", (proof._key,),
                ).fetchone()
                if (type(persisted) is not dict
                        or type(pending) is not dict
                        or pending.get("key") != proof._key
                        or canonical(pending.get("before_state")) != proof._before_state_json
                        or type(raw_command) is not tuple or len(raw_command) != 2
                        or type(raw_command[0]) is not str or type(raw_command[1]) is not str):
                    return False
                projected = self.ledger._snapshot_projection(db, persisted)
                actual = (projected["version"], _anchor_digest(projected))
                if (projected.get("timing_pending") != [proof._key]
                        or projected.get("pending_changes", {}).get("key") != proof._key
                        or actual != proof._after_anchor
                        or hashlib.sha256(raw_command[0].encode("utf-8")).hexdigest()
                            != proof._request_digest
                        or hashlib.sha256(raw_command[1].encode("utf-8")).hexdigest()
                            != proof._receipt_digest
                        or raw_command[0] != canonical(receipt.get("request"))
                        or raw_command[1] != canonical(receipt.get("result"))):
                    return False
            if (self._session_store.provisional_ledger_anchor() != proof._after_anchor
                    or self._session_ledger_anchor() != session_anchor):
                return False
            request = receipt.get("request") if type(receipt) is dict else None
            result = receipt.get("result") if type(receipt) is dict else None
            return bool(
                type(receipt) is dict
                and receipt.get("status") == "PENDING"
                and receipt.get("key") == proof._key
                and receipt.get("action") == proof._action
                and receipt.get("request_digest") == proof._request_digest
                and receipt.get("ledger_version") == proof._command_version
                and type(request) is dict
                and request.get("expected_version") == proof._expected_version
                and type(request.get("payload")) is dict
                and request["payload"].get("action") == proof._action
                and type(result) is dict
                and result.get("state") == "ACCEPTED"
                and result.get("version") == proof._command_version
                and result.get("timing_status") == "PENDING_DURABILITY_CHECK"
                and hashlib.sha256(canonical(result).encode("utf-8")).hexdigest()
                    == proof._receipt_digest
            )
        except Exception:
            return False

    @contextmanager
    def _admission_guard(
        self, precommit_guard=None, *, restore_gate=True,
        pending_manual_command_key=None,
    ):
        with self._commit_guard(retain_for_completion=True):
            self._session_store.assert_lease_owner()
            session_anchor, _actual_anchor = self._assert_session_ledger_anchor()
            previous_provisional = self._session_store.provisional_ledger_anchor()
            if previous_provisional is not None:
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_LEDGER_DIVERGED",
                    "a prior committed ledger change is still awaiting its session handle",
                )
            identity_baseline = (
                self._safe15_precommit_identity_baseline()
                if callable(precommit_guard) else None
            )
            original_fault = self.ledger.fault
            pending_proof = None
            verified_proof = False

            def commit_observer(proof):
                nonlocal pending_proof, verified_proof
                stage = getattr(proof, "_stage", None)
                self.ledger._validate_pending_durability_commit_proof(proof, stage=stage)
                if (proof._profile_lease is not self._session_store._profile_lease
                        or proof._before_anchor != session_anchor
                        or self._session_ledger_anchor() != session_anchor):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_LEDGER_DIVERGED",
                        "the committed command no longer matches its original session anchor",
                    )
                state = self.ledger.snapshot()
                actual = (state["version"], _anchor_digest(state))
                if actual != proof._after_anchor:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_LEDGER_DIVERGED",
                        "ledger changed after the exact command commit",
                    )
                if stage == "PENDING":
                    if (proof._expected_version != session_anchor[0]
                            or proof._command_version != session_anchor[0] + 1
                            or self._session_store.provisional_ledger_anchor()
                            != previous_provisional):
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_LEDGER_DIVERGED",
                            "the pending receipt is not the next command from this session anchor",
                        )
                    pending_proof = proof
                    self._session_store.note_provisional_ledger_state(state)
                    return
                if (stage != "VERIFIED" or pending_proof is None
                        or proof._key != pending_proof._key
                        or proof._action != pending_proof._action
                        or proof._expected_version != pending_proof._expected_version
                        or proof._command_version != pending_proof._command_version
                        or proof._request_digest != pending_proof._request_digest
                        or proof._before_anchor != pending_proof._before_anchor
                        or self._session_store.provisional_ledger_anchor()
                        != pending_proof._after_anchor):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_LEDGER_DIVERGED",
                        "the verified receipt does not match the pending command",
                    )
                self._session_store.note_provisional_ledger_state(state)
                verified_proof = True

            def fenced_fault(stage):
                result = original_fault(stage)
                if stage == "before_commit":
                    self._session_store.assert_lease_owner()
                    self._assert_restore_marker_absent(
                        allow_pending_cancel=not restore_gate,
                    )
                    current_session_anchor, _current_ledger_anchor = self._assert_session_ledger_anchor()
                    if current_session_anchor != session_anchor:
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_LEDGER_DIVERGED",
                            "session anchor changed during the admitted command",
                        )
                    if precommit_guard is not None:
                        self._run_precommit_identity_guard(
                            identity_baseline, fault_hook=fenced_fault, guard=precommit_guard,
                        )
                return result

            observer_scope = (
                self.ledger._pending_durability_commit_observer(commit_observer)
                if type(self.ledger) is PaperLedgerStore else nullcontext()
            )
            with observer_scope:
                self.ledger.fault = fenced_fault
                try:
                    yield
                    self._session_store.note_provisional_ledger_state(self.ledger.snapshot())
                except BaseException:
                    if not verified_proof:
                        preserve_pending = self._retain_exact_pending_manual_anchor(
                            pending_proof,
                            expected_command_key=pending_manual_command_key,
                            session_anchor=session_anchor,
                            previous_provisional=previous_provisional,
                        )
                        if not preserve_pending:
                            if previous_provisional is None:
                                self._session_store.clear_provisional_ledger_anchor()
                            else:
                                self._session_store._provisional_ledger_anchor = previous_provisional
                    raise
                finally:
                    self.ledger.fault = original_fault

    def _call(self, name, *args, precommit_guard=None, extra_admission_scope=None, **kwargs):
        if name == "preview_manual_order":
            self._session_store.assert_lease_owner()
            request = kwargs.get("request")
            allow_pending_cancel = (
                isinstance(request, Mapping)
                and request.get("operation") == "CANCEL"
            )
            self._assert_restore_marker_absent(
                allow_pending_cancel=allow_pending_cancel,
            )
            app_recheck = kwargs.pop("preview_recheck", None)
            baseline_session_head = self._session_store._read_verified()[2]
            self._assert_session_ledger_anchor()

            def preview_recheck():
                self._session_store.assert_lease_owner()
                self._assert_restore_marker_absent(
                    allow_pending_cancel=allow_pending_cancel,
                )
                if callable(app_recheck):
                    app_recheck()
                if self._session_store._read_verified()[2] != baseline_session_head:
                    raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
                self._assert_session_ledger_anchor()

            @contextmanager
            def preview_plan_scope():
                with self._session_store.coordinator_commit_guard():
                    self._session_store.assert_lease_owner()
                    self._assert_restore_marker_absent(
                        allow_pending_cancel=allow_pending_cancel,
                    )
                    if self._session_store._read_verified()[2] != baseline_session_head:
                        raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
                    self._assert_session_ledger_anchor()
                    yield

            result = getattr(self._coordinator, name)(
                *args,
                preview_recheck=preview_recheck,
                preview_plan_scope=preview_plan_scope,
                **kwargs,
            )
            self._session_store.assert_lease_owner()
            self._assert_restore_marker_absent(
                allow_pending_cancel=allow_pending_cancel,
            )
            return result
        if name in {"submit_intent", "submit_manual_order", "confirm_manual_order_preview", "replace_order"}:
            self._session_store.assert_lease_owner()
            restore_gate = True
            emergency_gate = getattr(
                self._coordinator, "_assert_emergency_stop_clear", None,
            )
            require_emergency_clear = name != "confirm_manual_order_preview"
            if name == "confirm_manual_order_preview":
                request = kwargs.get("request")
                require_emergency_clear = not (
                    isinstance(request, Mapping)
                    and request.get("operation") == "CANCEL"
                )
                command_key = request.get("command_key") if isinstance(request, Mapping) else None
                try:
                    saved = self._coordinator._manual_preview_record(command_key)
                except Exception:
                    saved = None
                saved_response = (
                    saved[1].get("response")
                    if isinstance(saved, tuple) and len(saved) == 2
                       and isinstance(saved[1], Mapping)
                    else None
                )
                if (isinstance(saved, tuple) and len(saved) == 2
                        and isinstance(saved_response, Mapping)
                        and saved_response.get("operation") == "CANCEL"):
                    restore_gate = False
            prior_guard = precommit_guard
            pending_manual_command_key = None
            if name == "confirm_manual_order_preview":
                request = kwargs.get("request")
                command_key = request.get("command_key") if isinstance(request, Mapping) else None
                saved_record = saved[1] if isinstance(saved, tuple) and len(saved) == 2 else None
                if (isinstance(saved_record, Mapping)
                        and saved_record.get("operation") in {"SUBMIT", "REPLACE"}
                        and type(command_key) is str and command_key):
                    pending_manual_command_key = (
                        "manual-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()
                        if saved_record.get("operation") == "SUBMIT" else command_key
                    )

            def combined_precommit_guard():
                if require_emergency_clear and callable(emergency_gate):
                    emergency_gate()
                if prior_guard is not None:
                    prior_guard()

            # Planning and RAW provider calls precede this scoped callback.
            # Its mutex covers final risk evaluation through the Ledger commit,
            # shared with policy saves and lock recovery, never model/quote I/O.
            @contextmanager
            def admission_scope():
                with self._admission_guard(
                    combined_precommit_guard,
                    restore_gate=restore_gate,
                    pending_manual_command_key=pending_manual_command_key,
                ):
                    # A confirmed batch holds the original quote-source scope
                    # only inside this child's Session fence and commit call.
                    with (extra_admission_scope() if extra_admission_scope is not None else nullcontext()):
                        yield

            return getattr(self._coordinator, name)(*args, **kwargs,
                admission_commit_guard=admission_scope)
        mutations = {"confirm", "confirm_phase", "confirm_phase_order_v2", "confirm_phase_terminal_order_v2", "confirm_manual_order_preview", "expire_unfilled", "resume", "stop", "cancel_order"}
        mutations.add("record_round_attribution")
        with self._commit_guard(retain_for_completion=name in mutations):
            self._session_store.assert_lease_owner()
            if name == "resume":
                prior_guard = precommit_guard

                def resume_guard():
                    self._assert_restore_marker_absent()
                    if prior_guard is not None:
                        prior_guard()

                precommit_guard = resume_guard
            if precommit_guard is None:
                result = getattr(self._coordinator, name)(*args, **kwargs)
            else:
                original_fault = self.ledger.fault

                def fenced_fault(stage):
                    result = original_fault(stage)
                    if stage == "before_commit":
                        self._session_store.assert_lease_owner()
                        precommit_guard()
                    return result

                self.ledger.fault = fenced_fault
                try:
                    result = getattr(self._coordinator, name)(*args, **kwargs)
                finally:
                    self.ledger.fault = original_fault
            should_anchor = name != "confirm_manual_order_preview" or (
                isinstance(result, Mapping)
                and result.get("status") in {"ACCEPTED", "CANCELLED", "REPLACED"}
            )
            if should_anchor and name in {"submit_intent", "submit_manual_order", "confirm_manual_order_preview", "confirm", "confirm_phase", "confirm_phase_order_v2", "confirm_phase_terminal_order_v2", "expire_unfilled", "resume", "stop",
                        "cancel_order", "replace_order", "record_round_attribution"}:
                self._session_store.note_provisional_ledger_state(self.ledger.snapshot())
            return result

    def submit_intent(self, *args, precommit_guard=None, **kwargs):
        return self._call("submit_intent", *args, precommit_guard=precommit_guard, **kwargs)

    def submit_manual_order(self, *args, precommit_guard=None, extra_admission_scope=None, **kwargs):
        return self._call("submit_manual_order", *args, precommit_guard=precommit_guard,
                          extra_admission_scope=extra_admission_scope, **kwargs)

    def preview_manual_order(self, *args, **kwargs):
        return self._call("preview_manual_order", *args, **kwargs)

    def confirm_manual_order_preview(self, *args, precommit_guard=None, **kwargs):
        return self._call(
            "confirm_manual_order_preview", *args,
            precommit_guard=precommit_guard, **kwargs,
        )

    def manual_order_plans(self, *args, **kwargs):
        return self._call("manual_order_plans", *args, **kwargs)

    def reconcile_manual_order(self, *args, **kwargs):
        return self._call("reconcile_manual_order", *args, **kwargs)

    def order_lifecycle_plans(self, *args, **kwargs):
        return self._call("order_lifecycle_plans", *args, **kwargs)

    def reconcile_order_lifecycle(self, *args, **kwargs):
        return self._call("reconcile_order_lifecycle", *args, **kwargs)

    def cancel_order(self, *args, **kwargs):
        return self._call("cancel_order", *args, **kwargs)

    def replace_order(self, *args, **kwargs):
        return self._call("replace_order", *args, **kwargs)

    def reconcile_intent(self, *args, **kwargs):
        return self._call("reconcile_intent", *args, **kwargs)

    def confirm(self, *args, **kwargs):
        return self._call("confirm", *args, **kwargs)

    def confirm_phase(self, *args, **kwargs):
        return self._call("confirm_phase", *args, **kwargs)

    def confirm_phase_order_v2(self, *args, **kwargs):
        return self._call("confirm_phase_order_v2", *args, **kwargs)

    def confirm_phase_terminal_order_v2(self, *args, **kwargs):
        return self._call("confirm_phase_terminal_order_v2", *args, **kwargs)

    def expire_unfilled(self, *args, **kwargs):
        return self._call("expire_unfilled", *args, **kwargs)

    def expiration_plans(self, *args, **kwargs):
        return self._call("expiration_plans", *args, **kwargs)

    def record_round_attribution(self, *args, **kwargs):
        return self._call("record_round_attribution", *args, precommit_guard=self._session_store.assert_lease_owner, **kwargs)

    def reconcile_round_attribution(self, *args, **kwargs):
        return self._call("reconcile_round_attribution", *args, **kwargs)

    def reconcile_expiration(self, *args, **kwargs):
        return self._call("reconcile_expiration", *args, **kwargs)

    def resume(self, *args, **kwargs):
        return self._call("resume", *args, **kwargs)

    def stop(self, *args, **kwargs):
        return self._call("stop", *args, **kwargs)


class _ResearchRuntime:
    def __init__(
        self,
        *,
        profile_dir: str | Path,
        snapshot_store: SnapshotStore,
        budget_client: BudgetedModelClient,
        strategy_version: str,
        research_clock: Callable[[], datetime | str],
        mode: str,
        decision_schema_version: int = 1,
        team_runner=None,
        team_runner_factory=None,
        team_record_store=None,
        knowledge_store=None,
        profile_lease=None,
    ):
        profile = Path(profile_dir)
        if not profile.is_dir():
            raise ApplicationRuntimeError("PROFILE_REQUIRED", "profile_dir must already exist")
        if not strategy_version.strip():
            raise ApplicationRuntimeError("STRATEGY_REQUIRED", "strategy_version is required")
        if mode not in {"PAPER", "SHADOW"}:
            raise ApplicationRuntimeError("MODE_INVALID", "runtime mode must be PAPER or SHADOW")
        if type(decision_schema_version) is not int or decision_schema_version not in {1, 2}:
            raise ApplicationRuntimeError("DECISION_SCHEMA_VERSION_INVALID", "unsupported intent contract version")
        if mode != "PAPER" and decision_schema_version != 1:
            raise ApplicationRuntimeError("DECISION_SCHEMA_VERSION_INVALID", "v2 is Paper-only")
        if team_runner is not None and team_runner_factory is not None:
            raise ApplicationRuntimeError("TEAM_RUNTIME_FACTORY_CONFLICT", "legacy and @2 team runners are mutually exclusive")
        if decision_schema_version == 2 and team_runner is not None:
            raise ApplicationRuntimeError("DECISION_SCHEMA_VERSION_INVALID", "v2 uses the single-call research path")
        if team_runner_factory is not None and (mode != "PAPER" or decision_schema_version != 2):
            raise ApplicationRuntimeError("TEAM_RUNTIME_FACTORY_SCOPE_INVALID", "@2 team factory requires PAPER decision schema v2")
        if team_runner_factory is not None and not callable(getattr(team_runner_factory, "prepare", None)):
            raise ApplicationRuntimeError("TEAM_RUNTIME_FACTORY_INVALID", "team factory must expose prepare")
        from aq_next.persistence.profile_lease import ProfileLease
        if profile_lease is not None:
            if type(profile_lease) is not ProfileLease:
                raise ApplicationRuntimeError("PROFILE_LEASE_INVALID", "runtime requires the exact profile lease")
            try:
                profile_lease.assert_owner()
                if profile_lease.profile_root.resolve(strict=True) != profile.resolve(strict=True):
                    raise ApplicationRuntimeError("PROFILE_LEASE_ROOT_MISMATCH", "runtime and lease roots differ")
            except ApplicationRuntimeError:
                raise
            except Exception as exc:
                raise ApplicationRuntimeError("PROFILE_LEASE_NOT_OWNER", "runtime lease is not current") from exc
        elif team_runner_factory is not None:
            raise ApplicationRuntimeError("PROFILE_LEASE_REQUIRED", "team runtime needs the original profile lease")
        if team_record_store is not None:
            from aq_next.research.team_runtime import require_profile_team_store
            try:
                team_record_store = require_profile_team_store(team_record_store, str(profile.resolve()))
            except Exception as exc:
                raise ApplicationRuntimeError("TEAM_RUNTIME_STORE_INVALID", "team store must be the original profile store") from exc
        if team_runner_factory is not None and team_record_store is None:
            raise ApplicationRuntimeError("TEAM_RUNTIME_STORE_REQUIRED", "@2 requires the original profile team store")
        if team_record_store is not None and (mode != "PAPER" or decision_schema_version != 2):
            raise ApplicationRuntimeError("TEAM_RUNTIME_STORE_SCOPE_INVALID", "team store is only valid for PAPER decision schema v2")
        self._profile_dir = profile.resolve()
        self._snapshot_store = snapshot_store
        self._snapshot_store_path = Path(snapshot_store.import_dir).resolve()
        self._budget_client = budget_client
        self._strategy_version = strategy_version.strip()
        self._research_clock = research_clock
        self._mode = mode
        self._decision_schema_version = decision_schema_version
        # Runtime phase valuation is an in-memory, exact-owner capability. It
        # is intentionally kept separate from the serialized research task and
        # result payloads. The thread-local scope pins one result to one model
        # dispatch/completion sequence; the display slot is only a temporary
        # read-model source for the existing local Workbench GET.
        self._phase_valuation_run = local()
        self._phase_valuation_binding = None
        self._phase_dispatch_lock = Lock()
        self._daily_replay_time_lock = Lock()
        self._phase_valuation_display_lock = Lock()
        self._phase_valuation_display_result = None
        self._phase_valuation_display_context = None
        self._team_runner = team_runner
        self._team_runner_factory = team_runner_factory
        self._team_record_store = team_record_store
        self.profile_lease = profile_lease
        # Long-term memory is only meaningful where the team path runs (PAPER).
        # Constructing the store touches no file; it is created on first write.
        self._knowledge_store = knowledge_store
        if self._knowledge_store is None and mode == "PAPER" and (
            team_runner is not None or team_runner_factory is not None
            or (self._profile_dir / "research-knowledge.sqlite3").is_file()
        ):
            from aq_next.persistence.knowledge import KnowledgeStore
            if profile_lease is None:
                raise ApplicationRuntimeError(
                    "PROFILE_LEASE_REQUIRED",
                    "profile knowledge requires the runtime's original lease",
                )
            self._knowledge_store = KnowledgeStore(
                self._profile_dir, profile_lease=profile_lease
            )
        if self._knowledge_store is not None:
            from aq_next.persistence.knowledge import KnowledgeStore
            if (type(self._knowledge_store) is not KnowledgeStore
                    or self._knowledge_store._profile_lease is not profile_lease
                    or self._knowledge_store.path != self._profile_dir / "research-knowledge.sqlite3"):
                raise ApplicationRuntimeError(
                    "KNOWLEDGE_PROFILE_BINDING_INVALID", "knowledge must belong to the runtime's original profile lease",
                )
        self._research_feedback = (
            {"status": "UNKNOWN", "error_code": "RESEARCH_FEEDBACK_NOT_CHECKED"}
            if self._knowledge_store is not None else {"status": "NOT_CONFIGURED", "error_code": None}
        )
        self._issued_snapshots: dict[int, tuple[Snapshot, str, Path]] = {}
        self._issued_results: dict[str, str] = {}
        self._result_snapshot_bindings: dict[str, dict] = {}
        self._automatic_permit_gate = None
        self._automatic_result_permits: dict[str, object] = {}
        self._result_expected_versions: dict[str, int] = {}
        self._accepted_intents: dict[tuple[str, str], tuple[str, int]] = {}
        self._prepared_acceptances: dict[tuple[str, str], tuple[str, int, str]] = {}
        self._confirmed_commands: dict[str, tuple[str, dict]] = {}
        self._anchored_ledger_state_hash: str | None = None
        self._anchored_ledger_version: int | None = None

    def _assert_runtime_active(self, *, repair_key: str | tuple[str, ...] | None = None) -> None:
        return None

    def _assert_research_allowed(self, _ledger_version: int | None) -> None:
        return None

    def import_snapshot(
        self,
        payload: str | bytes,
        *,
        cutoff: datetime,
        synthetic: bool = False,
        source_origin: SourceOrigin | None = None,
        _research_only: bool = False,
    ) -> Snapshot:
        self._assert_runtime_active()
        self._assert_snapshot_store_binding()
        snapshot = self._snapshot_store.import_json(
            payload,
            knowledge_cutoff=cutoff,
            synthetic=synthetic,
            source_origin=source_origin,
        )
        if not _research_only:
            self._issued_snapshots[id(snapshot)] = (snapshot, _fingerprint(snapshot), snapshot.stored_path.resolve())
        return snapshot

    @staticmethod
    def _snapshot_ref(snapshot: Snapshot) -> str:
        issuance_context = _fingerprint(
            {
                "content_hash": snapshot.content_hash,
                "knowledge_cutoff": snapshot.knowledge_cutoff,
                "data_origin": snapshot.source.origin,
            }
        )
        return f"{snapshot.snapshot_id}:{snapshot.revision_id}:{issuance_context}"

    def _verify_issued_snapshot(self, snapshot: Snapshot) -> None:
        self._assert_snapshot_store_binding()
        issued = self._issued_snapshots.get(id(snapshot))
        if (
            issued is None
            or issued[0] is not snapshot
            or issued[1] != _fingerprint(snapshot)
            or issued[2] != snapshot.stored_path.resolve()
        ):
            raise ApplicationRuntimeError("UNTRUSTED_SNAPSHOT", "snapshot was not issued unchanged by this runtime")
        try:
            stored = snapshot.stored_path.read_bytes()
        except OSError as exc:
            raise ApplicationRuntimeError("SNAPSHOT_STORAGE_INVALID", "stored snapshot bytes are unavailable") from exc
        if hashlib.sha256(stored).hexdigest() != snapshot.content_hash:
            raise ApplicationRuntimeError("SNAPSHOT_STORAGE_INVALID", "stored snapshot bytes no longer match content_hash")

    def _assert_snapshot_store_binding(self) -> None:
        if (
            type(self._snapshot_store) is not SnapshotStore
            or Path(self._snapshot_store.import_dir).resolve() != self._snapshot_store_path
            or not _inside(self._snapshot_store_path, self._profile_dir)
        ):
            raise ApplicationRuntimeError(
                "SNAPSHOT_STORE_BINDING_CHANGED",
                "snapshot store root no longer matches the profile-bound runtime",
            )

    def _ledger_version(self) -> int | None:
        return None

    @staticmethod
    def _instrument_ids(snapshot: Snapshot, symbols: Sequence[str]) -> tuple[str, ...]:
        if isinstance(symbols, (str, bytes)) or not symbols:
            raise ApplicationRuntimeError("TASK_SCOPE_INVALID", "symbols must be a non-empty sequence")
        by_name: dict[str, str] = {}
        for instrument in snapshot.instruments:
            by_name[instrument.symbol.upper()] = instrument.instrument_id
            by_name[instrument.instrument_id.upper()] = instrument.instrument_id
        result: list[str] = []
        for symbol in symbols:
            if not isinstance(symbol, str) or symbol.upper() not in by_name:
                raise ApplicationRuntimeError("INSTRUMENT_NOT_IN_SNAPSHOT", "requested symbol is absent from snapshot")
            instrument_id = by_name[symbol.upper()]
            if instrument_id in result:
                raise ApplicationRuntimeError("TASK_SCOPE_INVALID", "symbols contain a duplicate instrument")
            result.append(instrument_id)
        return tuple(result)

    @staticmethod
    def _evidence(snapshot: Snapshot, instrument_ids: tuple[str, ...]) -> tuple[dict, tuple[str, ...]]:
        selected = set(instrument_ids)
        instruments = {item.instrument_id: item for item in snapshot.instruments if item.instrument_id in selected}
        entries: list[dict] = []
        refs: list[str] = []

        def add(kind: str, instrument_id: str, value: dict) -> None:
            ref = f"{kind.lower()}:{snapshot.content_hash}:{instrument_id}"
            refs.append(ref)
            entries.append({"evidence_ref": ref, "kind": kind, "instrument_id": instrument_id, "value": value})

        for instrument_id in instrument_ids:
            instrument = instruments[instrument_id]
            raw_rows = [
                {
                    "trade_date": row.trade_date.isoformat(), "available_at": row.available_at.isoformat(),
                    "basis": row.basis.value, "open": _decimal_text(row.open), "high": _decimal_text(row.high),
                    "low": _decimal_text(row.low), "close": _decimal_text(row.close), "volume": row.volume,
                }
                for row in snapshot.raw_prices if row.instrument_id == instrument_id
            ]
            adjusted_rows = [
                {
                    "trade_date": row.trade_date.isoformat(), "available_at": row.available_at.isoformat(),
                    "basis": row.basis.value, "open": _decimal_text(row.open), "high": _decimal_text(row.high),
                    "low": _decimal_text(row.low), "close": _decimal_text(row.close), "volume": row.volume,
                    "adjustment_version": row.adjustment_version,
                }
                for row in snapshot.research_prices if row.instrument_id == instrument_id
            ]
            raw = raw_rows[-_MODEL_PRICE_ROW_LIMIT:]
            adjusted = adjusted_rows[-_MODEL_PRICE_ROW_LIMIT:]
            financials = [
                {
                    "period_end": row.period_end.isoformat(), "published_at": row.published_at.isoformat(),
                    "available_at": row.available_at.isoformat(),
                    "fields": {key: _decimal_text(value) for key, value in row.fields},
                    **(
                        {"provenance": _financial_provenance_value(row)}
                        if getattr(row, "provenance", ()) else {}
                    ),
                }
                for row in snapshot.financials if row.instrument_id == instrument_id
            ]
            response = next((row for row in snapshot.event_responses if row.instrument_id == instrument_id), None)
            events = {
                "status": response.status.value if response else "UNAVAILABLE",
                "available_at": response.available_at.isoformat() if response else None,
                "coverage_start": response.coverage_start.isoformat() if response and response.coverage_start else None,
                "coverage_end": response.coverage_end.isoformat() if response and response.coverage_end else None,
                "events": [
                    {
                        "event_id": item.event_id, "event_type": item.event_type,
                        "effective_date": item.effective_date.isoformat(),
                        "record_date": item.record_date.isoformat() if item.record_date else None,
                        "available_at": item.available_at.isoformat(), "fields": dict(item.fields),
                    }
                    for item in (response.events if response else ())
                ],
                "error": response.error if response else "provider did not supply equity-event evidence",
            }
            relevant_dates = {row["trade_date"] for row in raw}
            calendar = [
                {
                    "trade_date": row.trade_date.isoformat(), "is_trading_day": row.is_trading_day,
                    "available_at": row.available_at.isoformat(), "exchange": row.exchange,
                }
                for row in snapshot.calendar
                if row.exchange == instrument.exchange and row.trade_date.isoformat() in relevant_dates
            ]
            add("INSTRUMENT", instrument_id, {
                "symbol": instrument.symbol, "name": instrument.name, "exchange": instrument.exchange,
            })
            add("RAW_PRICE", instrument_id, {"rows": raw})
            add("RESEARCH_PRICE", instrument_id, {"rows": adjusted})
            financial_value = {"reports": financials}
            fetch_status = next((item for item in snapshot.source.financial_fetch_status
                                 if item.instrument_id == instrument_id), None)
            if fetch_status is not None:
                financial_value["fetch_status"] = {
                    "schema": "AQN-FINANCIAL-FETCH-STATUS/1", **_canonical_value(fetch_status),
                }
                financial_value["source_issues"] = list(snapshot.source.research_input_issues)
            add("FINANCIAL", instrument_id, financial_value)
            add("EQUITY_EVENT", instrument_id, events)
            add("CALENDAR", instrument_id, {"rows": calendar})
        evidence = {
            "schema": "AQN-RUNTIME-EVIDENCE/0.1",
            "snapshot_ref": _ResearchRuntime._snapshot_ref(snapshot),
            "snapshot_hash": snapshot.content_hash,
            "snapshot_at": snapshot.snapshot_at.isoformat(),
            "knowledge_cutoff": snapshot.knowledge_cutoff.isoformat(),
            "data_origin": snapshot.source.origin.value,
            "provider_id": snapshot.source.provider_id,
            "entries": entries,
        }
        return evidence, tuple(refs)

    @staticmethod
    def _personal_model_input_selections(snapshot: Snapshot, instrument_ids: tuple[str, ...]):
        from aq_next.data.snapshot_model_input import SnapshotModelInputSelection
        from aq_next.research.limited_sources import _MARKET_FIELDS, _financial_fields

        return tuple(
            SnapshotModelInputSelection(symbol, domain, fields, "RAW")
            for symbol in instrument_ids
            for domain, fields in (("MARKET", _MARKET_FIELDS), ("FINANCIAL", _financial_fields(snapshot, symbol)))
        )

    @staticmethod
    def _personal_snapshot_evidence(snapshot: Snapshot, instrument_ids: tuple[str, ...], resolution):
        """Project exact registry records; the task permit separately verifies authority."""
        from aq_next.data.snapshot_model_input import SnapshotModelInputResolution

        if type(resolution) is not SnapshotModelInputResolution:
            raise ApplicationRuntimeError("PERSONAL_RESEARCH_INPUT_INVALID", "original resolution required")
        payload = resolution.as_dict()
        if (payload.get("snapshot_id") != snapshot.snapshot_id
                or payload.get("content_hash") != snapshot.content_hash
                or payload.get("max_records_per_field") != 1):
            raise ApplicationRuntimeError("PERSONAL_RESEARCH_INPUT_INVALID", "snapshot resolution binding differs")
        evidence, _ = _ResearchRuntime._evidence(snapshot, instrument_ids)
        entries = []
        for entry in evidence["entries"]:
            kind, symbol = entry["kind"], entry["instrument_id"]
            if kind == "INSTRUMENT":
                entries.append(entry)
                continue
            if kind not in {"RAW_PRICE", "FINANCIAL"}:
                continue
            domain = "MARKET" if kind == "RAW_PRICE" else "FINANCIAL"
            fields = [row for row in payload["fields"] if row["instrument_id"] == symbol and row["domain"] == domain]
            projected = {}
            for field in fields:
                if field["status"] != "AVAILABLE":
                    continue
                for record in field["records"]:
                    if domain == "MARKET":
                        key = (record["trade_date"], record["available_at"], record["price_basis"])
                        row = projected.setdefault(key, {"trade_date": key[0], "available_at": key[1],
                                                         "basis": key[2], "units": {}})
                        row[field["field"]] = record["value"]
                    else:
                        key = (record["period_end"], record["published_at"], record["available_at"])
                        row = projected.setdefault(key, {"period_end": key[0], "published_at": key[1],
                                                         "available_at": key[2], "fields": {}, "units": {}})
                        row["fields"][field["field"]] = record["value"]
                    row["units"][field["field"]] = record["unit"]
            entry["value"] = {
                "rows" if kind == "RAW_PRICE" else "reports": list(projected.values()),
                "field_status": [{key: row[key] for key in ("field", "status", "reason_code")} for row in fields],
                "rights_status": "UNKNOWN", "usage_scope": "PERSONAL_NONCOMMERCIAL_LOCAL",
            }
            entries.append(entry)
        evidence["entries"] = entries
        evidence["personal_model_input"] = payload
        return evidence, tuple(row["evidence_ref"] for row in entries)

    def _personal_research_resources(self, application):
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        resources = getattr(application, "_runtime_qualification_resources", None)
        if (type(application) is not PaperApplication or application._runtime is not self
                or type(resources) is not PaperRuntimeResources
                or application._profile_lease is not self.profile_lease
                or resources.research_team_runner_factory is not self._team_runner_factory):
            raise ApplicationRuntimeError("PERSONAL_RESEARCH_OWNER_INVALID", "original application resources required")
        admission = resources.inspect_personal_research_admission(
            application=application, profile_lease=self.profile_lease, execution_policy=application._spec.policy,
        )
        if admission.get("status") != "ADMISSIBLE":
            code = next(iter(admission.get("reason_codes", ())), "PERSONAL_RESEARCH_NOT_ADMISSIBLE")
            raise ApplicationRuntimeError(code, "personal research admission denied")
        return resources

    def _position_evidence(
        self, snapshot: Snapshot, instrument_ids: tuple[str, ...], *, now: datetime
    ) -> tuple[list[dict], tuple[str, ...]]:
        """Return optional read-only portfolio facts for a Paper runtime.

        Shadow and research-only runtimes deliberately expose no account state.
        ApplicationRuntime overrides this with position/sellability labels only;
        quantities, cash, risk limits and write capabilities never enter the
        model context.
        """
        del snapshot, instrument_ids
        return [], ()

    def _assert_phase_valuation_current(self, snapshot=None, *, context=None):
        """Shadow and legacy runtimes have no phase-valuation capability."""
        del snapshot, context
        return None

    @contextmanager
    def _team_phase_dispatch_guard(self, runner, *, snapshot=None, context=None):
        """No-op base seam; ApplicationRuntime composes its bound guard."""
        del runner, snapshot, context
        yield

    @contextmanager
    def _budgeted_phase_dispatch_guard(self, request_id, snapshot, context=None):
        """No-op base seam; only the bound Paper consumer adds a send fence."""
        del request_id, snapshot, context
        yield

    @staticmethod
    def _local_model_evidence(evidence: dict, allowed_refs: tuple[str, ...]) -> dict:
        """Project complete evidence into the pinned model's small context.

        The immutable snapshot and the full evidence hash stay unchanged. The
        local Qwen context only needs a recent OHLCV window and the associated
        read-only facts; every projected entry keeps its original evidence
        reference so the strict response parser can still bind citations to
        the task's full evidence set.
        """
        compact: dict = {
            key: evidence[key]
            for key in ("knowledge_cutoff", "data_origin", "provider_id")
            if key in evidence
        }
        entries: list[dict] = []
        for entry in evidence.get("entries", ()):
            if not isinstance(entry, dict):
                continue
            if allowed_refs and entry.get("evidence_ref") not in allowed_refs:
                continue
            kind = entry.get("kind")
            value = entry.get("value")
            if not isinstance(value, dict):
                continue
            projected = dict(value)
            if kind in {"RAW_PRICE", "RESEARCH_PRICE"}:
                rows = value.get("rows", ())
                projected["rows"] = [
                    {
                        key: row[key]
                        for key in ("trade_date", "close", "volume")
                        if key in row
                    }
                    for row in rows[-2:]
                    if isinstance(row, dict)
                ]
            elif kind == "CALENDAR":
                rows = value.get("rows", ())
                projected["rows"] = [row for row in rows[-4:] if isinstance(row, dict)]
            elif kind == "FINANCIAL":
                reports = value.get("reports", ())
                compact_reports: list[dict] = []
                for row in reports[-4:]:
                    if not isinstance(row, dict):
                        continue
                    compact_report = {
                        key: dict(row[key]) if key == "fields" and isinstance(row.get(key), dict) else row[key]
                        for key in ("period_end", "published_at", "available_at", "fields")
                        if key in row
                    }
                    provenance = row.get("provenance")
                    if isinstance(provenance, dict):
                        # The immutable snapshot/evidence ref retains full
                        # endpoint and row hashes. The model needs the
                        # point-in-time and per-field unit/conversion lineage,
                        # not the repeated raw hashes or source URL.
                        provenance_fields = (
                            "schema", "provider_id", "source", "published_precision",
                            "first_observed_at", "observed_at", "upstream_update_at",
                            "point_in_time_policy", "research_input_only", "paper_confirmation",
                            "broker_capability", "live_capability",
                        )
                        compact_provenance = {
                            key: provenance[key] for key in provenance_fields if key in provenance
                        }
                        field_sources = provenance.get("field_sources")
                        if isinstance(field_sources, dict):
                            compact_provenance["field_sources"] = {
                                name: dict(details) if isinstance(details, dict) else details
                                for name, details in field_sources.items()
                            }
                        compact_report["provenance"] = compact_provenance
                    compact_reports.append(compact_report)
                projected["reports"] = compact_reports
                fetch_status = value.get("fetch_status")
                if isinstance(fetch_status, dict):
                    status_fields = (
                        "schema", "cache_status", "last_success_at", "last_attempt_at",
                        "failure_code", "pit_history_scope", "stale_fallback_policy",
                        "available_record_count",
                    )
                    projected["fetch_status"] = {
                        key: fetch_status[key] for key in status_fields if key in fetch_status
                    }
            elif kind == "NEWS_ANNOUNCEMENT":
                # The archive keeps every extracted page.  A 35-page filing is
                # already larger than the fixed 64 KiB local request, so the
                # model sees only the opening of each filing.  The full text
                # stays in the immutable snapshot and is not marked complete.
                projected = _project_news_for_local_model(value)
            elif kind == "EQUITY_EVENT":
                projected = {
                    key: value[key]
                    for key in ("status", "available_at", "coverage_start", "coverage_end", "error")
                    if key in value
                }
            entries.append({
                key: entry[key]
                for key in ("evidence_ref", "kind", "instrument_id")
                if key in entry
            } | {"value": projected})
        compact["entries"] = entries
        compact["projection"] = "recent local-model view; full evidence remains immutable"
        return compact

    def _team_local_projection(
        self, evidence: dict, evidence_refs: tuple[str, ...]
    ) -> tuple[dict, Mapping[str, str] | None]:
        """Project evidence for a team run and return its citation aliases.

        Team prompts require short evidence ids (``E1..En``), while the task
        stores full provider hashes.  The old implementation only created
        aliases for the pinned local model, so a remote model that correctly
        followed the prompt returned ``E2`` and the strict parser rejected it
        before later roles could run.  Remote models keep the complete evidence
        values; only the visible labels are shortened and resolved back before
        anything is persisted.
        """
        capability = getattr(self._budget_client, "_evidence", None)
        aliasable = [
            entry["evidence_ref"]
            for entry in evidence.get("entries", ())
            if isinstance(entry, dict) and isinstance(entry.get("evidence_ref"), str)
        ]
        aliases = {f"E{index}": ref for index, ref in enumerate(aliasable, 1)}
        alias_by_ref = {ref: f"E{index}" for index, ref in enumerate(aliasable, 1)}
        if getattr(getattr(capability, "origin", None), "value", None) == "VERIFIED_LOCAL_PROCESS":
            projected = self._local_model_evidence(evidence, tuple(evidence_refs))
        else:
            # Do not mutate the immutable evidence object used for provenance.
            # Remote providers retain all evidence values; only citation labels
            # are shortened for the role contract.
            import copy

            projected = copy.deepcopy(evidence)
        for entry in projected.get("entries", ()):
            if isinstance(entry, dict):
                ref = entry.get("evidence_ref")
                if isinstance(ref, str) and ref in alias_by_ref:
                    entry["evidence_ref"] = alias_by_ref[ref]
        return projected, aliases

    @staticmethod
    def _team_v2_reference_projection(
        evidence: dict, evidence_refs: tuple[str, ...]
    ) -> tuple[dict, Mapping[str, str]]:
        """Keep the complete qualified payload while shortening only citation ids.

        Team @2 binds its prompt/schema digest to ``compact=True``.  This
        projection must therefore preserve every evidence value and source
        field; unlike the legacy local-model projection it never truncates or
        rewrites account, news, financial, risk, or timing context.
        """
        import copy

        if not isinstance(evidence, dict) or not isinstance(evidence.get("entries"), (tuple, list)):
            raise ApplicationRuntimeError("TEAM_RUNTIME_EVIDENCE_INVALID", "@2 evidence envelope is invalid")
        projected = copy.deepcopy(evidence)
        refs = [
            entry["evidence_ref"] for entry in projected["entries"]
            if isinstance(entry, dict) and isinstance(entry.get("evidence_ref"), str)
        ]
        # Stable order and uniqueness preserve the task's original evidence
        # identity while preventing duplicate aliases from hiding a row.
        if len(refs) != len(set(refs)) or any(ref not in evidence_refs for ref in refs):
            raise ApplicationRuntimeError("TEAM_RUNTIME_EVIDENCE_INVALID", "evidence references are not canonical")
        aliases = {f"E{index}": ref for index, ref in enumerate(refs, 1)}
        alias_by_ref = {ref: alias for alias, ref in aliases.items()}
        for entry in projected["entries"]:
            if isinstance(entry, dict) and entry.get("evidence_ref") in alias_by_ref:
                entry["evidence_ref"] = alias_by_ref[entry["evidence_ref"]]
        return projected, aliases

    def research_snapshot(
        self,
        snapshot: Snapshot,
        *,
        task_id: str,
        expires_at: datetime,
        symbols: Sequence[str],
        mode: str,
        bounded_not_before: datetime | str | None = None,
        bounded_not_after: datetime | str | None = None,
        preset_activation_binding: Mapping[str, Any] | None = None,
        recovery_context: Mapping[str, Any] | None = None,
        personal_research_application=None,
    ) -> RuntimeResearchResult:
        self._phase_valuation_run.__dict__.clear()
        with self._phase_valuation_display_lock:
            self._phase_valuation_display_result = None
            self._phase_valuation_display_context = None
        self._assert_runtime_active()
        if mode != self._mode:
            raise ApplicationRuntimeError("MODE_MISMATCH", "requested mode does not match this runtime")
        self._verify_issued_snapshot(snapshot)
        if snapshot.status is not SnapshotStatus.READY and not snapshot.research_eligible:
            raise ApplicationRuntimeError("SNAPSHOT_BLOCKED", "snapshot has blocking evidence issues")
        if not task_id.strip():
            raise ApplicationRuntimeError("TASK_ID_REQUIRED", "task_id is required")
        if (bounded_not_before is None) != (bounded_not_after is None):
            raise ApplicationRuntimeError(
                "RESEARCH_CLOCK_BOUNDS_INVALID", "both research clock bounds are required"
            )
        not_before = (
            _instant(bounded_not_before, "bounded_not_before")
            if bounded_not_before is not None
            else None
        )
        not_after = (
            _instant(bounded_not_after, "bounded_not_after")
            if bounded_not_after is not None
            else None
        )
        if not_before is not None and not_before > not_after:
            raise ApplicationRuntimeError(
                "RESEARCH_CLOCK_BOUNDS_INVALID", "research clock bounds are reversed"
            )
        now = _instant(self._research_clock(), "research_clock")
        if not_before is not None and not not_before <= now <= not_after:
            raise ApplicationRuntimeError(
                "RESEARCH_CLOCK_OUTSIDE_BOUNDS", "research clock is outside the trusted interval"
            )
        expiry = _instant(expires_at, "expires_at")
        if snapshot.knowledge_cutoff > now or snapshot.snapshot_at > now:
            raise ApplicationRuntimeError("SNAPSHOT_FROM_FUTURE", "snapshot is later than the research clock")
        if expiry <= now:
            raise ApplicationRuntimeError("STALE_TASK", "expires_at must be in the future")
        instrument_ids = self._instrument_ids(snapshot, symbols)
        ledger_version_before = self._ledger_version()
        personal_resources = None
        if personal_research_application is None:
            self._assert_research_allowed(ledger_version_before)
        else:
            personal_resources = self._personal_research_resources(personal_research_application)
            if recovery_context is not None or self._ledger_version() != ledger_version_before:
                raise ApplicationRuntimeError("PERSONAL_RESEARCH_CONTROL_CHANGED", "personal task cannot adopt recovery authority")
        if recovery_context is None:
            gate = getattr(self, "_automatic_permit_gate", None)
            recovery_reader = getattr(gate, "current_team_recovery_permit", None)
            if callable(recovery_reader) and recovery_reader() is not None:
                raise ApplicationRuntimeError(
                    "PAPER_TEAM_RECOVERY_CONTEXT_INVALID",
                    "a recovery-only permit cannot launch an ordinary research task",
                )
        from aq_next.research.team_binding import MARKET_PAPER_EVIDENCE_KINDS, MARKET_PAPER_STRATEGY

        market_paper = self._strategy_version == MARKET_PAPER_STRATEGY
        if market_paper and (self._mode != "PAPER" or self._decision_schema_version != 2
                             or self._team_runner_factory is None or personal_resources is not None
                             or recovery_context is not None):
            raise ApplicationRuntimeError(
                "MARKET_PAPER_EXECUTION_SCOPE_NOT_READY", "market strategy requires a qualified Paper v2 task",
            )
        evidence, evidence_refs = self._evidence(snapshot, instrument_ids)
        personal_selections = None
        if personal_resources is not None:
            from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT, SnapshotModelInputRegistry

            registry = personal_resources.snapshot_model_input_registry
            if type(registry) is not SnapshotModelInputRegistry:
                raise ApplicationRuntimeError("PERSONAL_RESEARCH_INPUT_INVALID", "original registry required")
            personal_selections = self._personal_model_input_selections(snapshot, instrument_ids)
            resolution = registry.resolve(
                application=personal_research_application, snapshot_id=snapshot.snapshot_id,
                content_hash=snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
                snapshot_knowledge_cutoff=snapshot.knowledge_cutoff, selections=personal_selections,
                required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=1,
            )
            evidence, evidence_refs = self._personal_snapshot_evidence(snapshot, instrument_ids, resolution)
        if market_paper:
            entries = [entry for entry in evidence["entries"] if entry["kind"] in MARKET_PAPER_EVIDENCE_KINDS]
            evidence = {**evidence, "entries": entries}
            evidence_refs = tuple(entry["evidence_ref"] for entry in entries)
        else:
            evidence, evidence_refs = self._append_formal_news_evidence(
                snapshot, instrument_ids, evidence, evidence_refs,
            )
        instrument_ids, evidence, evidence_refs, scope_limitations = _complete_research_scope(
            instrument_ids, evidence, evidence_refs,
        )
        if personal_resources is not None and tuple(selection.instrument_id for selection in personal_selections[::2]) != instrument_ids:
            # Resolve the actual task subset again; never reuse a wider payload
            # with a narrowed task or silently relabel another instrument.
            personal_selections = self._personal_model_input_selections(snapshot, instrument_ids)
            resolution = registry.resolve(
                application=personal_research_application, snapshot_id=snapshot.snapshot_id,
                content_hash=snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
                snapshot_knowledge_cutoff=snapshot.knowledge_cutoff, selections=personal_selections,
                required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=1,
            )
            evidence, evidence_refs = self._personal_snapshot_evidence(snapshot, instrument_ids, resolution)
            evidence, evidence_refs = self._append_formal_news_evidence(snapshot, instrument_ids, evidence, evidence_refs)
        position_entries, position_refs = self._position_evidence(
            snapshot, instrument_ids, now=now
        )
        phase_scope = getattr(self._phase_valuation_run, "context", None)
        if position_entries:
            evidence["entries"].extend(position_entries)
            evidence_refs = evidence_refs + position_refs
        if recovery_context is not None:
            gate = getattr(self, "_automatic_permit_gate", None)
            permit_reader = getattr(gate, "current_team_recovery_permit", None)
            permit = permit_reader() if callable(permit_reader) else None
            fields = {"schema", "subject_id", "attempt_id", "task_id", "action"}
            if (self._mode != "PAPER" or self._decision_schema_version != 2
                    or type(recovery_context) is not dict or set(recovery_context) != fields
                    or recovery_context.get("schema") != "AQN-PAPER-TEAM-RECOVERY-CONTEXT/1"
                    or recovery_context.get("task_id") != task_id
                    or recovery_context.get("action") not in {"PAUSE", "STOP"}
                    or not callable(getattr(gate, "assert_team_recovery_permit", None))):
                raise ApplicationRuntimeError(
                    "PAPER_TEAM_RECOVERY_CONTEXT_INVALID",
                    "research recovery context is not bound to the original Paper team runtime",
                )
            try:
                gate.assert_team_recovery_permit(
                    permit,
                    subject_id=recovery_context["subject_id"],
                    attempt_id=recovery_context["attempt_id"],
                    task_id=task_id,
                )
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "PAPER_TEAM_RECOVERY_PERMIT_INVALID",
                    "research recovery permit is stale or superseded",
                ) from exc
            recovery_payload = {
                "schema": recovery_context["schema"],
                "subject_id": recovery_context["subject_id"],
                "attempt_id": recovery_context["attempt_id"],
                "action": recovery_context["action"],
                "decision_rule": (
                    "Use the unchanged strategy and approved risk. HOLD for every instrument means stay stopped. "
                    "Only a fully completed five-role synthesis containing a non-HOLD intent recommends RESUME; "
                    "ordinary Paper readiness, qualification, risk and account gates still decide whether RESUME commits."
                ),
                "authority_limits": (
                    "This evidence grants no order, quantity, account, strategy, risk, broker, or live authority."
                ),
            }
            attached = 0
            for entry in evidence.get("entries", ()):
                if (isinstance(entry, dict) and entry.get("kind") == "INSTRUMENT"
                        and isinstance(entry.get("value"), dict)):
                    entry["value"]["paper_control_recovery"] = dict(recovery_payload)
                    attached += 1
            if attached != len(instrument_ids):
                raise ApplicationRuntimeError(
                    "PAPER_TEAM_RECOVERY_EVIDENCE_INVALID",
                    "recovery directive was not attached to every current instrument",
                )
        evidence_bytes = json.dumps(
            evidence, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        task = ResearchTask(
            task_id.strip(), self._snapshot_ref(snapshot), self._strategy_version, instrument_ids,
            evidence_refs, now.isoformat(), expiry.isoformat(), snapshot.source.origin.value,
            self._decision_schema_version,
        )
        activation_binding = (
            _validate_preset_activation_binding(
                preset_activation_binding, task_key=task.task_id,
            )
            if preset_activation_binding is not None else None
        )
        completion: list[ModelCompletion] = []
        research_clock_calls = 0
        completed_at = None
        team_result = None
        team_context = None
        team_binding = None
        team_runtime_identity_value = None
        team_readings = None

        def causal_research_clock() -> str:
            nonlocal research_clock_calls, completed_at
            research_clock_calls += 1
            if research_clock_calls == 1:
                return now.isoformat()
            if research_clock_calls > 2:
                raise ResearchFailure("RESEARCH_CLOCK_READ_EXCEEDED")
            try:
                completed_at = _instant(self._research_clock(), "research_clock")
            except ApplicationRuntimeError as exc:
                raise ResearchFailure("COMPLETION_CLOCK_INVALID") from exc
            if completed_at < now:
                raise ResearchFailure("RESEARCH_CLOCK_ROLLBACK")
            return completed_at.isoformat()

        if self._team_runner_factory is not None and self._mode == "PAPER":
            personal_scope = (personal_resources.personal_research_task_context(
                application=personal_research_application, profile_lease=self.profile_lease,
                execution_policy=personal_research_application._spec.policy, task=task, snapshot=snapshot,
                evidence=evidence, evidence_refs=evidence_refs, requested_instrument_ids=instrument_ids,
                model_input_selections=personal_selections,
            ) if personal_resources is not None else nullcontext(None))
            with personal_scope as personal_permit:
                team_context, team_binding, team_runtime_identity_value, team_now, team_clock, team_readings = (
                    self._prepare_team_v2_context(
                        task, evidence, evidence_refs,
                        preset_activation_binding=activation_binding,
                        personal_research_context=personal_permit,
                    )
                )
                recalled_lessons: tuple[dict, ...] = ()
                if self._knowledge_store is not None and not market_paper:
                    recalled_lessons = self._knowledge_store.recall(task.instrument_ids)

                def unused_v2_complete(*_args, **_kwargs):
                    raise ResearchFailure("TEAM_V2_ROUTER_REQUIRED")

                try:
                    import copy

                    self._assert_phase_valuation_current(snapshot, context=phase_scope)
                    with self._team_phase_dispatch_guard(
                        team_context.runner, snapshot=snapshot, context=phase_scope,
                    ), (personal_permit.dispatch_guard(team_context) if personal_permit is not None else nullcontext()):
                        team_result = team_context.runner.run(
                            task=task, evidence=copy.deepcopy(evidence), evidence_refs=evidence_refs,
                            complete=unused_v2_complete, now=team_now,
                            completion_clock=team_clock,
                            local_projection=self._team_v2_reference_projection,
                            knowledge_context=recalled_lessons,
                            team_binding=team_binding,
                        )
                    self._assert_phase_valuation_current(snapshot, context=phase_scope)
                except (ResearchTeamError, ResearchFailure) as exc:
                    code = getattr(exc, "code", None)
                    failure = ApplicationRuntimeError(
                        "TEAM_RUNTIME_RESEARCH_FAILED",
                        code if isinstance(code, str) and code else type(exc).__name__,
                    )
                    # A failure may already have an original @2 archive, but it
                    # has no Session result. Carry only that exact verified run;
                    # failures before durable run creation keep no reference.
                    from aq_next.research.team_runtime import inspect_failed_team_run

                    if (isinstance(code, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", code)
                            and team_context.record_store.get_run(team_binding["run_id"]) is not None):
                        reference = inspect_failed_team_run(
                            team_context.record_store,
                            team_run_id=team_binding["run_id"],
                            expected_task_id=task.task_id, expected_error=code,
                            expected_snapshot_ref=task.snapshot_id,
                            expected_snapshot_hash=snapshot.content_hash,
                            runtime_identity=team_runtime_identity_value, task=task,
                        )
                        if reference["team_binding_hash"] != team_binding["binding_hash"]:
                            raise ApplicationRuntimeError(
                                "TEAM_RUNTIME_BINDING_INVALID", "failed run binding changed",
                            ) from exc
                        failure.team_failure_reference = reference
                    raise failure from exc
                finally:
                    fallback_owner = getattr(team_context, "cleanup_owner", None)
                    if fallback_owner is not None:
                        try:
                            fallback_owner.revoke_all()
                        except Exception as exc:
                            raise ApplicationRuntimeError(
                                "TEAM_RUNTIME_FALLBACK_CAPACITY_REVOKE_FAILED",
                                "discovered fallback capacity owner could not be revoked",
                            ) from exc
                _require_complete_team_analysis(team_result, task)
                intents = team_result.intents
                synthesis_receipt = team_result.synthesis_receipt
                expected_receipts = 0  # @2 receipts are proved by TeamRecordStore START/2 journals.
                if (not team_readings or len(team_readings) != len(team_binding["roles"]) + 1
                        or team_result.team_binding_hash != team_binding.get("binding_hash")):
                    raise ApplicationRuntimeError(
                        "TEAM_RUNTIME_COMPLETION_INVALID", "bound model role completion clocks and journal are required"
                    )
                completed_at = _instant(team_readings[-1].upper, "team_completion_clock.upper")
        elif self._team_runner is not None and self._mode == "PAPER":
            # Team path: one program-service role plus N independent model
            # roles, all sharing this runtime's single budget client/grant.
            # The two-read clock envelope is preserved: read 1 below, read 2
            # inside the runner once every role has finished.
            def team_complete(request_id: str, messages: list[dict], response_format) -> ModelCompletion:
                self._assert_phase_valuation_current(snapshot, context=phase_scope)
                with self._budgeted_phase_dispatch_guard(request_id, snapshot, phase_scope):
                    team_receipt = self._budget_client.complete(
                        request_id, messages, response_format=response_format
                    )
                self._assert_phase_valuation_current(snapshot, context=phase_scope)
                completion.append(team_receipt)
                return team_receipt

            now_text = causal_research_clock()
            recalled_lessons: tuple[dict, ...] = ()
            if self._knowledge_store is not None:
                # Read before the run: recall is what makes an earlier lesson
                # influence a later decision.  A failure here must not silently
                # degrade into "no history", so it propagates.
                recalled_lessons = self._knowledge_store.recall(task.instrument_ids)
            try:
                team_result = self._team_runner.run(
                    task=task, evidence=evidence, evidence_refs=evidence_refs,
                    complete=team_complete, now=now_text,
                    completion_clock=causal_research_clock,
                    local_projection=self._team_local_projection,
                    knowledge_context=recalled_lessons,
                )
            except (ResearchTeamError, ResearchFailure) as exc:
                raise ApplicationRuntimeError("RESEARCH_FAILED", str(exc)) from exc
            _require_complete_team_analysis(team_result, task)
            intents = team_result.intents
            synthesis_receipt: ModelCompletion | None = team_result.synthesis_receipt
            # Receipts are asserted against the number of model calls the runner
            # actually made (4 for the full team, never relaxed to ">= 1").
            expected_receipts = sum(
                int(record.usage.get("calls", 0) or 0)
                for record in team_result.role_records
                if record.role_kind == TEAM_MODEL_KIND
            )
        else:
            if self._team_runner is not None:
                # A team runner may only serve the PAPER path (U-01 / R8).
                raise ApplicationRuntimeError("RESEARCH_FAILED", TEAM_UNSUPPORTED_MODE)
            expected_receipts = 1
            research_task = task
            model_evidence = evidence
            model_capability = getattr(self._budget_client, "_evidence", None)
            local_ref_aliases: dict[str, str] = {}
            if getattr(getattr(model_capability, "origin", None), "value", None) == "VERIFIED_LOCAL_PROCESS":
                local_refs_list: list[str] = []
                for entry in evidence.get("entries", ()):
                    if not isinstance(entry, dict) or not isinstance(entry.get("evidence_ref"), str):
                        continue
                    kind = entry.get("kind")
                    if kind in {"INSTRUMENT", "RAW_PRICE", "POSITION_STATE"}:
                        local_refs_list.append(entry["evidence_ref"])
                full_local_refs = tuple(local_refs_list)
                local_refs = tuple(f"E{index}" for index in range(1, len(full_local_refs) + 1))
                local_ref_aliases = dict(zip(local_refs, full_local_refs))
                research_task = ResearchTask(
                    task.task_id, task.snapshot_id, task.strategy_version,
                    task.instrument_ids, local_refs, task.created_at,
                    task.expires_at, task.data_origin, task.decision_schema_version,
                )
                model_evidence = self._local_model_evidence(evidence, full_local_refs)
                for entry in model_evidence.get("entries", ()):
                    if isinstance(entry, dict):
                        entry["evidence_ref"] = local_ref_aliases.get(
                            entry.get("evidence_ref"), entry.get("evidence_ref")
                        )

            def complete(messages: list[dict]) -> str:
                self._assert_phase_valuation_current(snapshot, context=phase_scope)
                model_format = research_response_format(task)
                # The pinned local Qwen context is exactly 4096 tokens.  The
                # full task-bound JSON schema repeats long evidence hashes and
                # can consume the context before the actual evidence is read.
                # Keep the provider request compact for that one capability;
                # the runtime still applies the same strict parse_intents
                # validation after the response, so a provider cannot widen the
                # intent schema or escape task/evidence binding.
                capability = getattr(self._budget_client, "_evidence", None)
                if getattr(getattr(capability, "origin", None), "value", None) == "VERIFIED_LOCAL_PROCESS":
                    model_format = compact_research_response_format(research_task)
                request_id = "research:" + task.task_id
                with self._budgeted_phase_dispatch_guard(request_id, snapshot, phase_scope):
                    receipt = self._budget_client.complete(
                        request_id,
                        messages,
                        response_format=model_format,
                    )
                self._assert_phase_valuation_current(snapshot, context=phase_scope)
                completion.append(receipt)
                return receipt.content

            try:
                intents = research(
                    research_task, model_evidence, complete=complete,
                    clock=causal_research_clock,
                    model_origin="BUDGETED_MODEL",
                    compact_prompt=research_task is not task,
                    evidence_ref_aliases=local_ref_aliases or None,
                )
            except ResearchFailure as exc:
                raise ApplicationRuntimeError("RESEARCH_FAILED", str(exc)) from exc
            synthesis_receipt = None

        if completed_at is None or (
            team_context is None and research_clock_calls != 2
        ):
            raise ApplicationRuntimeError(
                "RESEARCH_COMPLETION_TIME_MISSING", "research completion time was not observed"
            )
        if team_context is None and len(completion) != expected_receipts:
            raise ApplicationRuntimeError(
                "MODEL_RECEIPT_MISSING",
                f"research expected {expected_receipts} model receipts but observed {len(completion)}",
            )
        self._assert_phase_valuation_current(snapshot, context=phase_scope)
        receipt = synthesis_receipt if synthesis_receipt is not None else completion[0]
        ledger_version_after = self._ledger_version()
        provenance = ResearchProvenance(
            task.snapshot_id, snapshot.content_hash, snapshot.source.origin.value,
            receipt.evidence_origin.value, receipt.model_location.value, receipt.provider_id,
            receipt.model, receipt.real_ai_verified, hashlib.sha256(evidence_bytes).hexdigest(), evidence_refs,
        )
        acceptable = (
            self._mode == "PAPER"
            and snapshot.source.origin in {SourceOrigin.SYNTHETIC, SourceOrigin.OBSERVED_FREE}
            # OBSERVED_FREE snapshots may be research-eligible while they
            # correctly lack financial/equity disclosures.  Those missing
            # facts remain visible to the model; no other validation issue is
            # allowed through this gate.
            and (snapshot.status is SnapshotStatus.READY or snapshot.research_eligible)
            and ledger_version_before == ledger_version_after
        )
        result = RuntimeResearchResult(
            "", self._mode, task, intents, provenance, acceptable, ledger_version_after,
            completed_at.isoformat(),
            team_result.run_record.run_id if team_context is not None else None,
            team_binding["binding_hash"] if team_context is not None else None,
            activation_binding,
            scope_limitations,
        )
        result_id = _fingerprint(_research_result_unsigned(result))
        result = RuntimeResearchResult(
            result_id, self._mode, task, intents, provenance, acceptable, ledger_version_after,
            completed_at.isoformat(),
            team_result.run_record.run_id if team_context is not None else None,
            team_binding["binding_hash"] if team_context is not None else None,
            activation_binding,
            scope_limitations,
        )
        if team_result is not None and (self._team_runner is not None or team_context is not None):
            # Link the immutable team run record to the final research result id
            # (R14): the record is persisted only after the fingerprint is known.
            active_team_runner = team_context.runner if team_context is not None else self._team_runner
            active_team_runner.finalize_run(team_result.run_record, result_id)
            if team_context is not None:
                from aq_next.research.team_runtime import verify_completed_team_run
                try:
                    verify_completed_team_run(
                        team_context.record_store,
                        task=task,
                        result_id=result_id,
                        team_run_id=team_result.run_record.run_id,
                        binding_hash=team_binding["binding_hash"],
                        snapshot_hash=str(evidence.get("snapshot_hash") or ""),
                        runtime_identity=team_runtime_identity_value,
                        intents=tuple(intents),
                        expected_created_at=team_now,
                        preset_activation_binding=activation_binding,
                    )
                except Exception as exc:
                    raise ApplicationRuntimeError(
                        "TEAM_RUNTIME_JOURNAL_MISMATCH", "completed team journal did not verify"
                    ) from exc
        if team_result is not None and self._knowledge_store is not None:
            # Long-term memory write.  It happens only after the result id
            # exists, so a recalled lesson always points at a durable result.
            # A storage failure is raised rather than swallowed: silently
            # degrading into "no memory" is the exact defect this store exists
            # to remove, and a write failure here means the profile is unwritable.
            limitations: tuple[str, ...] = ()
            for record in team_result.role_records:
                if record.role_id == "synthesizer":
                    limitations = tuple(record.limitations)
                    break
            for intent in intents:
                self._knowledge_store.record_lesson(
                    run_id=team_result.run_record.run_id,
                    instrument_id=intent.instrument_id,
                    # Part of the lesson identity: a retry that produces a
                    # different answer is a different lesson, not a collision.
                    response_hash=intent.response_hash,
                    snapshot_hash=snapshot.content_hash,
                    strategy_version=task.strategy_version,
                    action=intent.action,
                    rationale=intent.rationale,
                    counter_evidence=intent.counter_evidence,
                    invalidation_conditions=intent.invalidation_conditions,
                    limitations=limitations,
                    created_at=completed_at.isoformat(),
                )
        session_store = getattr(self, "_session_store", None)
        if session_store is not None:
            try:
                self._assert_runtime_active()
                session_store.record_research(
                    result,
                    snapshot_cutoff=snapshot.knowledge_cutoff.isoformat(),
                    snapshot_id=snapshot.snapshot_id,
                    snapshot_revision_id=snapshot.revision_id,
                    result_fingerprint=_research_result_fingerprint(result),
                )
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "RESEARCH_HANDLE_NOT_DURABLE", "research completed but its issuer handle was not persisted"
                ) from exc
        self._result_snapshot_bindings[result_id] = {
            "snapshot_ref": result.provenance.snapshot_ref,
            "snapshot_content_hash": result.provenance.snapshot_content_hash,
            "snapshot_id": snapshot.snapshot_id,
            "snapshot_revision_id": snapshot.revision_id,
            "snapshot_cutoff": snapshot.knowledge_cutoff.isoformat(),
            "snapshot_origin": result.provenance.data_origin,
        }
        self._issued_results[result_id] = _research_result_fingerprint(result)
        if ledger_version_after is not None:
            self._result_expected_versions[result_id] = ledger_version_after
        return result

    def _append_formal_news_evidence(
        self,
        snapshot: Snapshot,
        instrument_ids: tuple[str, ...],
        evidence: dict,
        evidence_refs: tuple[str, ...],
    ) -> tuple[dict, tuple[str, ...]]:
        """Bind source-qualified or explicit missing NEWS evidence per security."""
        if self._mode != "PAPER" or self._team_runner_factory is None:
            return evidence, evidence_refs
        from aq_next.data.equity_disclosures import (
            REQUIRED_LOCAL_USES,
            EquityDisclosureProviderRegistry,
            DisclosureCoverageResolution,
            build_runtime_news_resolution_entry,
        )
        from aq_next.research.team_factory import PaperTeamRunnerFactory

        if type(self._team_runner_factory) is not PaperTeamRunnerFactory:
            # Historical controlled factories remain test harnesses; they do
            # not create the formal resource-owned NEWS dispatch capability.
            return evidence, evidence_refs
        registry = self._team_runner_factory.disclosure_registry
        if type(registry) is not EquityDisclosureProviderRegistry:
            raise ApplicationRuntimeError("PAPER_NEWS_NOT_READY", "registered issuer disclosure source is unavailable")
        try:
            resolutions = self._team_runner_factory.resolve_disclosure_resolutions(
                snapshot, instrument_ids, required_uses=REQUIRED_LOCAL_USES,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str):
                code = "DISCLOSURE_COVERAGE_UNAVAILABLE"
            raise ApplicationRuntimeError("PAPER_NEWS_NOT_READY", code) from None
        if type(resolutions) is not dict or set(resolutions) != set(instrument_ids):
            raise ApplicationRuntimeError("PAPER_NEWS_NOT_READY", "DISCLOSURE_COVERAGE_SCOPE_INVALID")
        cutoff = snapshot.knowledge_cutoff.isoformat()
        for instrument_id in instrument_ids:
            resolution = resolutions[instrument_id]
            if (type(resolution) is not DisclosureCoverageResolution
                    or resolution.instrument_id != instrument_id
                    or _instant(resolution.knowledge_cutoff, "disclosure.knowledge_cutoff")
                    != _instant(cutoff, "snapshot.knowledge_cutoff")):
                raise ApplicationRuntimeError("PAPER_NEWS_NOT_READY", "DISCLOSURE_RESOLUTION_SCOPE_INVALID")
            entry = build_runtime_news_resolution_entry(snapshot.content_hash, resolution)
            evidence["entries"].append(entry)
            evidence_refs = evidence_refs + (entry["evidence_ref"],)
        return evidence, evidence_refs

    def _bind_automatic_permit_result(self, result, gate, permit) -> None:
        if (gate is not getattr(self, "_automatic_permit_gate", None)
                or getattr(getattr(result, "task", None), "decision_schema_version", 1) != 2
                or self._issued_results.get(getattr(result, "result_id", None))
                != _research_result_fingerprint(result)):
            raise ApplicationRuntimeError("AUTO_RESEARCH_PERMIT_BINDING_INVALID", "result is not issued for this automatic run")
        gate.assert_permit(permit)
        self._automatic_result_permits[result.result_id] = permit.run_id

    def status(self) -> dict:
        return {
            "mode": self._mode,
            "strategy_version": self._strategy_version,
            "ledger_capability": False,
            "broker_capability": False,
            "live_capability": False,
            "research_team": self._team_runner is not None or self._team_runner_factory is not None,
        }


class ShadowResearchRuntime(_ResearchRuntime):
    """Research-only capability; no Paper ledger, coordinator, jobs or session handle."""

    def __init__(
        self,
        *,
        profile_dir: str | Path,
        snapshot_store: SnapshotStore,
        budget_client: BudgetedModelClient,
        strategy_version: str,
        research_clock: Callable[[], datetime | str],
    ):
        super().__init__(
            profile_dir=profile_dir, snapshot_store=snapshot_store, budget_client=budget_client,
            strategy_version=strategy_version, research_clock=research_clock, mode="SHADOW",
        )


class ApplicationRuntime(_ResearchRuntime):
    """Synthetic-only Paper runtime with an injected, already initialized ledger."""

    def __init__(
        self,
        *,
        profile_dir: str | Path,
        snapshot_store: SnapshotStore,
        budget_client: BudgetedModelClient,
        ledger: PaperLedgerStore,
        coordinator: PaperCoordinator,
        strategy_version: str,
        research_clock: Callable[[], datetime | str],
        decision_schema_version: int = 1,
        session_store=None,
        repair_prepared: bool = True,
        team_runner=None,
        team_runner_factory=None,
        team_record_store=None,
        knowledge_store=None,
        valuation_resolver=None,
    ):
        from aq_next.persistence.profile_lease import ProfileLease
        profile_lease = getattr(ledger, "profile_lease", None)
        try:
            if (
                type(profile_lease) is not ProfileLease
                or getattr(coordinator, "profile_lease", None) is not profile_lease
                or getattr(snapshot_store, "_profile_lease", None) is not profile_lease
                or (session_store is not None and getattr(session_store, "_profile_lease", None) is not profile_lease)
            ):
                raise ApplicationRuntimeError(
                    "PROFILE_LEASE_OWNER_MISMATCH",
                    "runtime, Ledger, Coordinator, SnapshotStore and Session must share the original lease",
                )
            profile_lease.assert_owner()
            if profile_lease.profile_root.resolve(strict=True) != Path(profile_dir).resolve(strict=True):
                raise ApplicationRuntimeError(
                    "PROFILE_LEASE_ROOT_MISMATCH", "runtime and lease roots differ"
                )
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PROFILE_LEASE_NOT_OWNER", "runtime's original lease is not current"
            ) from exc
        super().__init__(
            profile_dir=profile_dir, snapshot_store=snapshot_store, budget_client=budget_client,
            strategy_version=strategy_version, research_clock=research_clock, mode="PAPER",
            team_runner=team_runner, team_runner_factory=team_runner_factory,
            team_record_store=team_record_store, knowledge_store=knowledge_store,
            decision_schema_version=decision_schema_version, profile_lease=profile_lease,
        )
        if coordinator.ledger is not ledger:
            raise ApplicationRuntimeError("COORDINATOR_MISMATCH", "coordinator must own the injected ledger")
        if (
            not _inside(ledger.path, self._profile_dir)
            or not _inside(coordinator.jobs_path, self._profile_dir)
            or not _inside(snapshot_store.import_dir, self._profile_dir)
        ):
            raise ApplicationRuntimeError(
                "PROFILE_BOUNDARY", "Paper ledger, jobs and snapshot imports must be inside profile_dir"
            )
        state = ledger.snapshot()
        if state["origin"] not in {"SYNTHETIC", "PAPER_DEFAULT"}:
            raise ApplicationRuntimeError(
                "PAPER_LEDGER_ORIGIN_REQUIRED",
                "runtime accepts SYNTHETIC factory ledgers or PAPER_DEFAULT user accounts",
            )
        self._ledger = ledger
        self._coordinator = coordinator
        self._emergency_control_owner = None
        self._automatic_phase_intent_inputs = local()
        self._close_available_preview_scope = local()
        self._valuation_resolver = valuation_resolver
        # Frozen CONFIG/7 facts only, never model/source/execution authority.
        self._daily_research_spec = None
        self._daily_research_execution = local()
        self._daily_scope_task_validator = None
        self._session_store = session_store
        self._session_metadata = None
        self._session_metadata_owner = None
        self._recovered_results: dict[str, RuntimeResearchResult] = {}
        self._pending_recovery_repairs: list[dict] = []
        self._pending_lifecycle_recovery_repairs: list[dict] = []
        self._pending_attribution_recovery_repairs: list[dict] = []
        if session_store is not None:
            from aq_next.paper_session import PaperSessionError, PaperSessionStore
            if type(session_store) is not PaperSessionStore:
                raise ApplicationRuntimeError("PAPER_SESSION_STORE_INVALID", "session store must be an exact trusted store")
            self._session_metadata_owner = (
                session_store,
                session_store._profile_lease,
                session_store.profile_dir,
                session_store._configuration_digest,
            )
            session_store.bind_runtime_state(state, coordinator.jobs_path)
            try:
                self._session_metadata = session_store.verify_context(
                    ledger_state=state, strategy_version=self._strategy_version,
                    jobs_path=coordinator.jobs_path,
                )
            except PaperSessionError as exc:
                if str(exc) != "PAPER_SESSION_JOBS_BINDING_MISMATCH":
                    raise
                self._session_metadata = session_store.repair_interrupted_jobs_anchor(
                    ledger_state=state, strategy_version=self._strategy_version,
                    jobs_path=coordinator.jobs_path, coordinator=coordinator,
                )
            self._anchored_ledger_version = self._session_metadata["initial_ledger_version"]
            self._anchored_ledger_state_hash = self._session_metadata["initial_ledger_state_hash"]
            self._coordinator = _LeaseFencedCoordinator(coordinator, session_store)
            self._restore_persistent_handles(repair_prepared=repair_prepared)
            if repair_prepared:
                self._sync_research_feedback()

    def _sync_research_feedback(self) -> None:
        """Repair the derived memory from original Session/Jobs/Ledger facts only.

        No trade, model, source request or financial calculation is permitted
        here. An interrupted append remains discoverable in Session; exact fill
        keys make both post-commit failures and cold recovery idempotent.
        """
        if self._knowledge_store is None:
            return
        if self._session_store is None:
            self._research_feedback = {
                "status": "UNKNOWN", "error_code": "RESEARCH_FEEDBACK_SESSION_REQUIRED",
            }
            return
        try:
            self._append_research_feedback()
        except Exception as exc:
            # Never expose arbitrary exception text, and never alter a committed
            # financial receipt. The original immutable handles are the retry queue.
            code = getattr(exc, "code", None)
            if code is None and isinstance(exc, ValueError) and str(exc) in {
                "RESEARCH_FEEDBACK_BINDING_INVALID", "KNOWLEDGE_IMMUTABILITY_VIOLATION",
                "KNOWLEDGE_LESSON_NOT_FOUND", "KNOWLEDGE_LESSON_INVALID", "KNOWLEDGE_OUTCOME_KEY_INVALID",
            }:
                code = str(exc)
            self._research_feedback = {
                "status": "PENDING", "error_code": "RESEARCH_FEEDBACK_PENDING",
                "cause_code": code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{2,79}", code) else None,
            }
        else:
            self._research_feedback = {"status": "CURRENT", "error_code": None}

    def _append_research_feedback(self) -> None:
        from aq_next.persistence.knowledge import KnowledgeStore
        from aq_next.research.team import ResearchTeamRunner

        def require(condition):
            if not condition:
                raise ValueError("RESEARCH_FEEDBACK_BINDING_INVALID")

        store = self._knowledge_store
        require(type(store) is KnowledgeStore and store._profile_lease is self.profile_lease
                and store.path == self._profile_dir / "research-knowledge.sqlite3")
        self._assert_runtime_active()
        state = self._ledger.snapshot()
        meta, rows = self._session_store.load()
        require(meta["account_id"] == state["account_id"]
                and all(meta[key] == self._session_metadata[key]
                        for key in ("account_id", "profile_binding", "session_id")))
        research_rows = {key: (body, binding_hash) for key, kind, body, binding_hash, _seq in rows
                         if kind == "RESEARCH"}
        acceptances = {}
        for _key, kind, body, binding_hash, _seq in rows:
            if kind == "ACCEPTANCE" and body["receipt"].get("state") == "ACCEPTED":
                acceptances.setdefault(body["receipt"]["order_id"], []).append((body, binding_hash))
        verified_lessons = {}
        for _key, kind, body, binding_hash, _seq in rows:
            if kind != "CONFIRMATION":
                continue
            receipt, binding = body["receipt"], body["binding"]
            result = receipt.get("result", {})
            progress = receipt.get("fill_progress")
            if progress is not None:
                # Cumulative progress is not a new fill. Only the event's own
                # positive delta may append an outcome, including a final partial.
                if type(result.get("fill_quantity")) is not int or result["fill_quantity"] <= 0:
                    continue
            elif receipt.get("state") != "FILLED":
                continue
            order_id = binding["order_id"]
            linked = acceptances.get(order_id, [])
            if not linked:
                continue  # Manual/unattributed orders never borrow a nearby lesson.
            require(len(linked) == 1)
            require(_fingerprint(binding) == binding_hash
                    and all(binding.get(key) == meta[key] for key in ("account_id", "profile_binding", "session_id"))
                    and binding.get("mode") == "PAPER"
                    and binding.get("receipt_hash") == _fingerprint(receipt)
                    and binding.get("event_evidence_hash") == _fingerprint(body["event_evidence"])
                    and binding.get("ledger_version") == receipt.get("version")
                    and receipt.get("order_id") == order_id)
            command = self._ledger.command_receipt(binding["command_key"])
            payload = command.get("request", {}).get("payload", {})
            require(command.get("status") == "COMMITTED"
                    and command.get("action") in {"CONFIRM", "CONFIRM_PHASE_V2"}
                    and command.get("result") == receipt
                    and payload.get("order_id") == order_id
                    and payload.get("evidence") == body["event_evidence"]
                    and command["request"]["expected_version"] + 1 == receipt["version"])
            order = state["orders"][order_id]
            terms = order["terms"]
            if order_id not in verified_lessons:
                accepted, accepted_hash = linked[0]
                ab = accepted["binding"]
                require(_fingerprint(ab) == accepted_hash
                        and all(ab.get(key) == meta[key] for key in ("account_id", "profile_binding", "session_id"))
                        and ab.get("mode") == "PAPER"
                        and ab.get("receipt_hash") == _fingerprint(accepted["receipt"]))
                research_body, research_hash = research_rows["research:" + ab["result_id"]]
                research, _fingerprint_value = self._decode_persisted_research(
                    meta, research_body, research_body["binding"], research_hash,
                )
                require(ab.get("research_binding_hash") == research_hash)
                intent = research.intent_for(ab["instrument_id"])
                kwargs = _research_causality_kwargs(research, research_body["binding"])
                if research.preset_activation_binding is not None:
                    kwargs["preset_activation_binding"] = research.preset_activation_binding
                verified = self._coordinator.reconcile_intent(
                    intent, target_date=ab["target_date"], policy_id=ab["policy_id"],
                    calendar_id=ab["calendar_id"], expected_version=ab["expected_version"],
                    require_durable_order_receipt=True, **kwargs,
                )
                raw, sizing = _split_acceptance_receipt(verified, intent)
                require(raw == accepted["receipt"] and sizing == accepted.get("sizing")
                        and raw.get("order_id") == order_id
                        and raw.get("version") == ab.get("command_version")
                        and canonical_instrument_identity(terms["instrument_id"]) == canonical_instrument_identity(intent.instrument_id)
                        and terms["strategy_id"] == intent.strategy_version
                        and terms["target_date"] == ab["target_date"])
                run_id = research.team_run_id or ResearchTeamRunner._run_id(research.task)
                legacy_run = None
                if research.team_run_id is None:
                    from aq_next.research.team_records import TeamRecordStore
                    legacy_run = TeamRecordStore(self._profile_dir, profile_lease=self.profile_lease).get_run(run_id)
                lesson = store.lesson_for(run_id=run_id, instrument_id=intent.instrument_id,
                                          response_hash=intent.response_hash)
                if lesson is None:
                    require(research.team_run_id is None and legacy_run is None)
                    # Single-call research and old unrecorded decisions have no
                    # lesson to resolve; do not create a retrospective thesis.
                    verified_lessons[order_id] = None
                    continue
                if research.team_run_id is None:
                    require(type(legacy_run) is dict and legacy_run.get("status") == "COMPLETED"
                            and legacy_run.get("result_id") == research.result_id
                            and legacy_run.get("task_id") == intent.task_id
                            and legacy_run.get("snapshot_ref") == research.task.snapshot_id
                            and legacy_run.get("strategy_version") == intent.strategy_version)
                require(lesson["snapshot_hash"] == research.provenance.snapshot_content_hash
                        and lesson["strategy_version"] == intent.strategy_version
                        and lesson["action"] == intent.action
                        and lesson["created_at"] == research.research_completed_at)
                verified_lessons[order_id] = (lesson, research, intent, raw)
            verified = verified_lessons[order_id]
            if verified is None:
                continue
            lesson, research, intent, accepted_receipt = verified
            if progress is not None:
                fills = [fill for fill in progress["fills"]
                         if fill.get("event_identity") == result.get("event_identity")
                         and fill.get("cumulative_quantity") == result.get("filled_quantity")]
                require(len(fills) == 1)
                fill = fills[0]
                require(fill in order["fill_progress"]["fills"]
                        and fill["quantity"] == result["fill_quantity"]
                        and all(fill.get(key) == result.get(key) for key in
                                ("price", "gross", "fees", "confirmed_at", "raw_facts_digest")))
                fill_ref = {"event_identity": fill["event_identity"],
                            "cumulative_quantity": fill["cumulative_quantity"]}
                quantity = fill["quantity"]
            else:
                require(order["state"] == "FILLED" and order["result"] == result)
                fill, fill_ref, quantity = result, {"order_id": order_id}, terms["quantity"]
            require(type(quantity) is int and quantity > 0
                    and type(fill.get("confirmed_at")) is str)
            evidence = result.get("evidence", body["event_evidence"])
            detail = {
                "schema": "AQN-KNOWLEDGE-PAPER-FILL/1",
                "account_id": meta["account_id"], "run_id": lesson["run_id"],
                "research_result_id": research.result_id, "task_id": intent.task_id,
                "intent_response_hash": intent.response_hash, "instrument_id": intent.instrument_id,
                "strategy_version": intent.strategy_version, "order_id": order_id,
                "side": terms["side"], "target_date": terms["target_date"],
                "acceptance_version": accepted_receipt["version"],
                "confirmation_key": binding["command_key"], "confirmation_version": receipt["version"],
                "receipt_digest": binding["receipt_hash"], "fill_ref": fill_ref,
                "quantity": quantity, "price": fill.get("price"), "gross": fill.get("gross"),
                "fees": fill.get("fees"), "fee_lines": fill.get("fee_lines"),
                "cost_basis": fill.get("cost_basis"),
                "occurred_at": fill.get("occurred_at", evidence.get("occurred_at")),
                "available_at": fill.get("available_at", evidence.get("available_at")),
                "confirmed_at": fill["confirmed_at"], "ledger_origin": state["origin"],
                "evidence_origin": evidence.get("origin"), "source_provider": evidence.get("source_provider"),
                "evidence_digest": binding["event_evidence_hash"],
                "execution_mode": "PAPER_SIMULATION",
                # No per-fill PnL is persisted by these Ledger contracts. The
                # account aggregate is not this lesson's result, even for SELL.
                "realized_pnl": None,
            }
            detail["unknown_fields"] = [key for key, value in detail.items() if value is None]
            store.record_outcome(
                lesson_id=lesson["lesson_id"], outcome="FILL_CONFIRMED",
                resolved_at=fill["confirmed_at"], realized_pnl=None, detail=detail,
                outcome_key=_fingerprint({"account_id": meta["account_id"],
                                          "order_id": order_id, "fill_ref": fill_ref}),
            )

    def _prepare_phase_valuation_consumer_binding(
        self, application, resources, phase_owner, resources_scope_reader, *,
        allow_unwired: bool = False,
    ):
        """Validate a proposed App/Resources phase binding without changing it."""
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry

        coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
        policy = getattr(getattr(application, "_spec", None), "policy", None)
        registry = getattr(phase_owner, "_phase_evidence_registry", None)
        snapshot_resolver = getattr(resources, "snapshot_resolver", None)
        phase_runtime = getattr(phase_owner, "_runtime", None)
        if (
            type(self) is not ApplicationRuntime
            or type(allow_unwired) is not bool
            or getattr(application, "_runtime", None) is not self
            or type(phase_owner) is not ObservedPaperMarketData
            or type(registry) is not PhaseEvidenceProviderRegistry
            or (phase_runtime is not self and not (allow_unwired and phase_runtime is None))
            or getattr(phase_owner, "_clock", None) is not self._ledger.clock
            or getattr(snapshot_resolver, "__self__", None) is not phase_owner
            or getattr(resources, "ledger_clock", None) is not self._ledger.clock
            or getattr(resources, "snapshot_store", None) is not self._snapshot_store
            or getattr(resources_scope_reader, "__self__", None) is not None
            or not callable(resources_scope_reader)
            or not callable(getattr(policy, "manifest", None))
            or self.profile_lease is not getattr(application, "_profile_lease", None)
        ):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH",
                "phase valuation proposal is not bound to the original PaperApplication owners",
            )
        manifest_text = canonical(policy.manifest())
        binding = (
            application, resources, phase_owner, registry, policy, manifest_text,
            resources_scope_reader, coordinator, self.profile_lease,
            self._snapshot_store, self._ledger.clock,
        )
        current = self._phase_valuation_binding
        if current is not None and (
            type(current) is not tuple
            or len(current) != len(binding)
            or any(current[index] is not binding[index] for index in (0, 1, 2, 3, 4, 6, 7, 8, 9, 10))
            or current[5] != manifest_text
        ):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH",
                "phase valuation owner cannot be rebound",
            )
        coordinator_resolver = getattr(coordinator, "_phase_selection_resolver", None)
        coordinator_reader = getattr(coordinator, "_phase_selection_resources_scope_digest", None)
        if current is not None:
            if coordinator_resolver is not phase_owner or coordinator_reader is not resources_scope_reader:
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_BINDING_MISMATCH",
                    "the installed phase valuation binding no longer matches its Coordinator",
                )
        elif allow_unwired:
            if (
                (coordinator_resolver is not None and coordinator_resolver is not phase_owner)
                or (coordinator_reader is not None and coordinator_reader is not resources_scope_reader)
            ):
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_BINDING_MISMATCH",
                    "Coordinator already carries a different phase valuation owner",
                )
        elif coordinator_resolver is not phase_owner or coordinator_reader is not resources_scope_reader:
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH",
                "phase valuation must use the original PaperApplication Coordinator binding",
            )
        return binding

    def _bind_phase_valuation_consumer(
        self, application, resources, phase_owner, resources_scope_reader,
    ) -> None:
        """Bind Runtime to the already-verified App/Resources phase owner.

        This is a reference to the existing owner and policy, not a second
        source registry or capability. It is installed only by the original
        PaperApplication owner-binding path.
        """
        binding = self._prepare_phase_valuation_consumer_binding(
            application, resources, phase_owner, resources_scope_reader,
        )
        if self._phase_valuation_binding is None:
            self._phase_valuation_binding = binding

    def _assert_phase_valuation_binding(self):
        binding = self._phase_valuation_binding
        if binding is None:
            return None
        (application, resources, phase_owner, registry, policy, manifest_text,
         scope_reader, coordinator, lease, snapshot_store, clock) = binding
        current_coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry

        if (
            application._runtime is not self
            or application._profile_lease is not lease
            or application._spec.policy is not policy
            or canonical(policy.manifest()) != manifest_text
            or resources.snapshot_store is not snapshot_store
            or resources.snapshot_resolver.__self__ is not phase_owner
            or resources.ledger_clock is not clock
            or self._ledger.clock is not clock
            or phase_owner._runtime is not self
            or phase_owner._clock is not clock
            or phase_owner._phase_evidence_registry is not registry
            or type(phase_owner) is not ObservedPaperMarketData
            or type(registry) is not PhaseEvidenceProviderRegistry
            or current_coordinator is not coordinator
            or coordinator._phase_selection_resolver is not phase_owner
            or coordinator._phase_selection_resources_scope_digest is not scope_reader
            or self.profile_lease is not lease
        ):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH",
                "original phase valuation owner, policy, or Resources binding changed",
            )
        return binding

    @staticmethod
    def _phase_route(reading, target_date):
        from aq_next.data.paper_phase_evidence import plan_auto_phase_order_route

        route = plan_auto_phase_order_route(reading, target_date=target_date)
        if getattr(route, "status", None) != "ROUTE":
            code = getattr(route, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "PHASE_ROUTE_NOT_READY",
                "trusted clock does not identify one exact automatic research phase",
            )
        return "CONTINUOUS" if route.route_id == "CONTINUOUS_V8" else route.route_id

    def _phase_valuation_request_context(self, state, requested, target_date):
        """Build the request only from the bound route, policy and trusted clock."""
        binding = self._assert_phase_valuation_binding()
        if binding is None:
            clock = getattr(getattr(self._ledger, "clock", None), "commit_reading", None)
        else:
            (application, _resources, phase_owner, registry, policy, manifest_text,
             scope_reader, _coordinator, _lease, _snapshot_store, clock) = binding
            clock = getattr(clock, "commit_reading", None)
        reader = clock if callable(clock) else None
        if not callable(reader):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_CLOCK_NOT_READY", "the original trusted clock has no local commit reading",
            )
        try:
            reading = reader()
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "PHASE_VALUATION_CLOCK_NOT_READY",
                "the original trusted clock reading is unavailable",
            ) from exc
        if type(reading) is not ClockReading or reading.lower > reading.upper:
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_CLOCK_INVALID", "the original trusted clock interval is invalid",
            )
        phase_id = self._phase_route(reading, target_date)
        if binding is None:
            if phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"}:
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_SOURCE_NOT_READY",
                    "reference phases require the original bound valuation owner",
                )
            return None
        is_close_auction = phase_id == "CLOSE_AUCTION"
        if phase_id not in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"} and not is_close_auction:
            return {"phase_id": phase_id, "reading": reading, "result": None}

        from aq_next.data.paper_phase_valuation import (
            PhaseValuationRequest, CloseAuctionValuationRequest,
        )

        policy_manifest = policy.manifest()
        phase_source = phase_continuous_source_capability(policy_manifest)
        try:
            phase_row = _phase_manifest_row(phase_source, phase_id) if phase_source is not None else None
        except Exception:
            phase_row = None
        expected_kind = "CLOSING_PRICE" if phase_id == "FIXED_PRICE_MATCH" else "LIMIT"
        if phase_source is None or phase_row is None or phase_row.get("order_kind") != expected_kind:
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_SOURCE_NOT_READY", "the original policy has no registered reference phase",
            )
        expected_policy_digest = hashlib.sha256(canonical(policy_manifest).encode("utf-8")).hexdigest()
        if canonical(policy_manifest) != manifest_text:
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH", "the bound execution policy changed",
            )
        try:
            scope_digest = scope_reader()
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "PHASE_VALUATION_RESOURCES_SCOPE_NOT_READY",
                "the original Resources scope is unavailable",
            ) from exc
        try:
            request_type = CloseAuctionValuationRequest if is_close_auction else PhaseValuationRequest
            request = request_type(
                state["account_id"], state["version"], requested, target_date,
                phase_id, expected_policy_digest, phase_source["phase_manifest_digest"],
                scope_digest, reading,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "PHASE_VALUATION_REQUEST_INVALID",
                "the original phase valuation request could not be bound",
            ) from exc
        resolver = getattr(phase_owner, "phase_valuation_marks", None)
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        if (
            type(registry) is not type(phase_owner._phase_evidence_registry)
            or getattr(resolver, "__self__", None) is not phase_owner
            or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.phase_valuation_marks
        ):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_SOURCE_NOT_READY", "the original phase valuation method is unavailable",
            )
        return {
            "phase_id": phase_id, "reading": reading, "request": request,
            "owner": phase_owner, "registry": registry, "binding": binding,
            "kind": "CLOSE_AUCTION" if is_close_auction else "PHASE_REFERENCE",
        }

    def _issue_phase_valuation(self, context, state, requested, target_date, snapshot):
        if context is None or context.get("phase_id") not in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}:
            return None
        from aq_next.data.paper_phase_valuation import (
            PhaseValuationRequest, PhaseValuationResult, validate_issued_valuation,
        )

        request = context.get("request")
        owner = context.get("owner")
        registry = context.get("registry")
        reading = context.get("reading")
        if (
            type(request) is not PhaseValuationRequest
            or context.get("binding") is not self._phase_valuation_binding
            or request.account_id != state.get("account_id")
            or request.ledger_version != state.get("version")
            or request.instrument_ids != requested
            or request.target_date != target_date
            or request.phase_id != context.get("phase_id")
            or type(reading) is not ClockReading
            or owner is not self._assert_phase_valuation_binding()[2]
            or registry is not owner._phase_evidence_registry
        ):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH", "the phase valuation request differs from the live account scope",
            )
        try:
            result = owner.phase_valuation_marks(request)
            current_reading = self._ledger.clock.commit_reading()
            value = validate_issued_valuation(result, current_reading)
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "PHASE_VALUATION_MARKS_UNAVAILABLE",
                "a complete live whole-account reference valuation is unavailable",
            ) from exc
        if (
            type(result) is not PhaseValuationResult
            or result.registry is not registry
            or result.request != request
            or value.get("account_id") != state.get("account_id")
            or value.get("ledger_version") != state.get("version")
            or value.get("target_date") != target_date
            or value.get("phase_id") != context.get("phase_id")
            or value.get("instrument_ids") != list(requested)
        ):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_BINDING_MISMATCH", "the issued valuation does not match the original request",
            )
        try:
            if type(snapshot) is not Snapshot:
                raise ValueError("Snapshot type")
            cutoff = snapshot.knowledge_cutoff
            if type(cutoff) is str:
                cutoff = instant(cutoff)
            if (type(cutoff) is not datetime or cutoff.tzinfo is None
                    or cutoff.utcoffset() is None):
                raise ValueError("Snapshot cutoff type")
            if any(
                instant(mark["event_time"]) > cutoff
                or instant(mark["available_at"]) > cutoff
                for mark in value["marks"]
            ):
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_SNAPSHOT_CUTOFF_MISMATCH",
                    "reference evidence was unavailable at the issued Snapshot cutoff",
                )
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_SNAPSHOT_CUTOFF_MISMATCH",
                "Snapshot cutoff or reference event time is invalid",
            ) from exc
        after = self._ledger.snapshot()
        if (
            after.get("account_id") != state.get("account_id")
            or after.get("version") != state.get("version")
            or self._assert_phase_valuation_binding() is not context["binding"]
        ):
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_LEDGER_VERSION_CHANGED", "account or owner changed while reference marks were read",
            )
        context.update(
            result=result, value=value, reading=current_reading,
            snapshot=snapshot, snapshot_id=snapshot.snapshot_id,
            snapshot_revision_id=snapshot.revision_id,
            snapshot_content_hash=snapshot.content_hash,
            snapshot_cutoff=snapshot.knowledge_cutoff,
        )
        self._phase_valuation_run.context = context
        with self._phase_valuation_display_lock:
            self._phase_valuation_display_result = result
            self._phase_valuation_display_context = context
        return context

    def _issue_close_auction_valuation(self, context, state, requested, target_date, snapshot):
        if context is None or context.get("phase_id") != "CLOSE_AUCTION":
            return None
        from aq_next.data.paper_phase_valuation import (
            CLOSE_AUCTION_SCHEMA, CloseAuctionValuationRequest,
            CloseAuctionValuationResolution,
            validate_issued_close_auction_valuation,
        )

        request = context.get("request")
        owner = context.get("owner")
        registry = context.get("registry")
        binding = context.get("binding")
        reading = context.get("reading")
        current_binding = self._assert_phase_valuation_binding()
        if (
            type(request) is not CloseAuctionValuationRequest
            or context.get("kind") != "CLOSE_AUCTION"
            or binding is not self._phase_valuation_binding
            or current_binding is not binding
            or request.account_id != state.get("account_id")
            or request.ledger_version != state.get("version")
            or request.instrument_ids != requested
            or request.target_date != target_date
            or request.phase_id != "CLOSE_AUCTION"
            or type(reading) is not ClockReading
            or owner is not current_binding[2]
            or registry is not current_binding[3]
            or registry is not owner._phase_evidence_registry
        ):
            raise ApplicationRuntimeError(
                "CLOSE_AUCTION_VALUATION_BINDING_MISMATCH",
                "the CLOSE request differs from the live account or original Registry binding",
            )
        try:
            result = owner.phase_valuation_marks(request)
            current_reading = self._ledger.clock.commit_reading()
            payload = validate_issued_close_auction_valuation(result, request, current_reading)
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "CLOSE_AUCTION_VALUATION_MARKS_UNAVAILABLE",
                "a complete live pre-final CLOSE valuation is unavailable",
            ) from exc
        if (
            type(result) is not CloseAuctionValuationResolution
            or result.request_digest != request.request_digest
            or result.capability is None
            or result.capability._registry is not registry
            or result.status not in {"SOURCE_QUALIFIED", "CONTROLLED"}
            or payload.get("account_id") != state.get("account_id")
            or payload.get("ledger_version") != state.get("version")
            or payload.get("target_date") != target_date
            or payload.get("phase_id") != "CLOSE_AUCTION"
            or payload.get("instrument_ids") != list(requested)
        ):
            raise ApplicationRuntimeError(
                "CLOSE_AUCTION_VALUATION_BINDING_MISMATCH",
                "the issued CLOSE payload does not match the exact request",
            )
        try:
            if type(snapshot) is not Snapshot:
                raise ValueError("Snapshot type")
            cutoff = snapshot.knowledge_cutoff
            if type(cutoff) is str:
                cutoff = instant(cutoff)
            if type(cutoff) is not datetime or cutoff.tzinfo is None or cutoff.utcoffset() is None:
                raise ValueError("Snapshot cutoff type")
            if any(
                instant(mark[time_key]) > cutoff
                for mark in payload["marks"]
                for time_key in ("source_as_of", "publisher_available_at", "acquired_at")
            ):
                raise ApplicationRuntimeError(
                    "CLOSE_AUCTION_VALUATION_SNAPSHOT_CUTOFF_MISMATCH",
                    "CLOSE evidence was unavailable at the issued Snapshot cutoff",
                )
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError(
                "CLOSE_AUCTION_VALUATION_SNAPSHOT_CUTOFF_MISMATCH",
                "Snapshot cutoff or CLOSE evidence time is invalid",
            ) from exc
        after = self._ledger.snapshot()
        lease_assert = getattr(binding[8], "assert_owner", None)
        if callable(lease_assert):
            lease_assert()
        if (
            after.get("account_id") != state.get("account_id")
            or after.get("version") != state.get("version")
            or self._assert_phase_valuation_binding() is not binding
        ):
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_LEDGER_VERSION_CHANGED",
                "account or owner changed while CLOSE marks were read",
            )
        value = {
            "schema": CLOSE_AUCTION_SCHEMA,
            **payload,
            "evidence_class": result.status,
            "marks": [
                {**mark, "provider_id": payload["provider_id"], "event_time": mark["source_as_of"]}
                for mark in payload["marks"]
            ],
        }
        value.pop("schema_id", None)
        unsigned = {key: item for key, item in value.items() if key != "digest"}
        value["digest"] = hashlib.sha256(canonical(unsigned).encode("utf-8")).hexdigest()
        context.update(
            result=result, value=value, payload=payload, reading=current_reading,
            requested=requested,
            snapshot=snapshot, snapshot_id=snapshot.snapshot_id,
            snapshot_revision_id=snapshot.revision_id,
            snapshot_content_hash=snapshot.content_hash,
            snapshot_cutoff=snapshot.knowledge_cutoff,
        )
        self._phase_valuation_run.context = context
        return context

    def _assert_phase_valuation_current(self, snapshot=None, *, context=None):
        if context is None:
            context = getattr(self._phase_valuation_run, "context", None)
        if not isinstance(context, dict) or context.get("result") is None:
            return None
        if context.get("kind") == "CLOSE_AUCTION":
            return self._assert_close_auction_valuation_current(snapshot, context=context)
        from aq_next.data.paper_phase_valuation import validate_issued_valuation

        try:
            binding = self._assert_phase_valuation_binding()
            request = context["request"]
            if (
                type(snapshot) is not Snapshot or snapshot is not context.get("snapshot")
                or snapshot.snapshot_id != context.get("snapshot_id")
                or snapshot.revision_id != context.get("snapshot_revision_id")
                or snapshot.content_hash != context.get("snapshot_content_hash")
                or snapshot.knowledge_cutoff != context.get("snapshot_cutoff")
            ):
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_SNAPSHOT_BINDING_MISMATCH",
                    "the original issued Snapshot or cutoff changed during research",
                )
            self._verify_issued_snapshot(snapshot)
            reading = self._ledger.clock.commit_reading()
            phase_id = self._phase_route(reading, request.target_date)
            state = self._ledger.snapshot()
            scope_digest = binding[6]()
            if (
                binding is not context.get("binding")
                or phase_id != request.phase_id
                or reading.origin != request.requested_at.origin
                or scope_digest != request.resources_scope_digest
                or state.get("account_id") != request.account_id
                or state.get("version") != request.ledger_version
            ):
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_BINDING_MISMATCH", "the phase route, owner, scope, or Ledger changed",
                )
            return validate_issued_valuation(context["result"], reading)
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "PHASE_VALUATION_CAPABILITY_NOT_CURRENT",
                "the phase valuation is expired, revoked, or no longer bound",
            ) from exc

    def _assert_close_auction_valuation_current(self, snapshot=None, *, context):
        from aq_next.data.paper_phase_valuation import (
            validate_issued_close_auction_valuation,
        )
        try:
            binding = self._assert_phase_valuation_binding()
            request = context["request"]
            if (
                type(snapshot) is not Snapshot or snapshot is not context.get("snapshot")
                or snapshot.snapshot_id != context.get("snapshot_id")
                or snapshot.revision_id != context.get("snapshot_revision_id")
                or snapshot.content_hash != context.get("snapshot_content_hash")
                or snapshot.knowledge_cutoff != context.get("snapshot_cutoff")
            ):
                raise ApplicationRuntimeError(
                    "CLOSE_AUCTION_VALUATION_SNAPSHOT_BINDING_MISMATCH",
                    "the original Snapshot or cutoff changed during CLOSE research",
                )
            self._verify_issued_snapshot(snapshot)
            reading = self._ledger.clock.commit_reading()
            phase_id = self._phase_route(reading, request.target_date)
            state = self._ledger.snapshot()
            scope_digest = binding[6]()
            lease_assert = getattr(binding[8], "assert_owner", None)
            if callable(lease_assert):
                lease_assert()
            if (
                binding is not context.get("binding")
                or phase_id != "CLOSE_AUCTION"
                or reading.origin != request.requested_at.origin
                or scope_digest != request.resources_scope_digest
                or state.get("account_id") != request.account_id
                or state.get("version") != request.ledger_version
                or context.get("registry") is not binding[3]
                or context.get("owner") is not binding[2]
                or request.instrument_ids != tuple(context.get("requested", request.instrument_ids))
            ):
                raise ApplicationRuntimeError(
                    "CLOSE_AUCTION_VALUATION_BINDING_MISMATCH",
                    "the CLOSE route, owner, scope, or Ledger changed",
                )
            return validate_issued_close_auction_valuation(context["result"], request, reading)
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ApplicationRuntimeError(
                code if type(code) is str else "CLOSE_AUCTION_VALUATION_CAPABILITY_NOT_CURRENT",
                "the CLOSE valuation is expired, revoked, or no longer bound",
            ) from exc

    @contextmanager
    def _budgeted_phase_dispatch_guard(self, request_id, snapshot, context=None):
        """Compose local phase capability validation into the exact model send.

        The original client dispatch method and all existing budget guards are
        retained. The exact request ID and captured context are closed over so
        worker-thread execution cannot lose the validation through thread-local
        state. The short-lived method override is serialized per Runtime and
        restored exactly after the existing synchronous client call.
        """
        if context is None:
            context = getattr(self._phase_valuation_run, "context", None)
        if not isinstance(context, dict) or context.get("result") is None:
            yield
            return
        client = self._budget_client
        instance_dict = getattr(client, "__dict__", None)
        original = getattr(client, "_execute_prepared", None)
        if type(instance_dict) is not dict or not callable(original):
            raise ApplicationRuntimeError(
                "PHASE_VALUATION_DISPATCH_GUARD_UNAVAILABLE",
                "the original BudgetedModelClient pre-dispatch seam is unavailable",
            )
        with self._phase_dispatch_lock:
            # Re-read after the lock; this also rejects a third-party wrapper
            # that replaced the exact bound client method while waiting.
            original = getattr(client, "_execute_prepared", None)
            if not callable(original):
                raise ApplicationRuntimeError(
                    "PHASE_VALUATION_DISPATCH_GUARD_UNAVAILABLE",
                    "the original BudgetedModelClient pre-dispatch seam changed",
                )
            had_instance_override = "_execute_prepared" in instance_dict
            old_instance_value = instance_dict.get("_execute_prepared")

            def guarded_execute(actual_request_id, prepared, *args, **kwargs):
                if actual_request_id != request_id:
                    return original(actual_request_id, prepared, *args, **kwargs)
                prior_guard = kwargs.get("pre_dispatch_guard")

                def validate_then_prior_guard():
                    try:
                        self._assert_phase_valuation_current(snapshot, context=context)
                    except ApplicationRuntimeError as exc:
                        return exc.code
                    if prior_guard is not None:
                        return prior_guard()
                    return None

                kwargs["pre_dispatch_guard"] = validate_then_prior_guard
                return original(actual_request_id, prepared, *args, **kwargs)

            client._execute_prepared = guarded_execute
            try:
                yield
            finally:
                if getattr(client, "_execute_prepared", None) is not guarded_execute:
                    raise ApplicationRuntimeError(
                        "PHASE_VALUATION_DISPATCH_BINDING_CHANGED",
                        "the original model client pre-dispatch method changed during research",
                    )
                if had_instance_override:
                    client._execute_prepared = old_instance_value
                else:
                    del instance_dict["_execute_prepared"]

    @contextmanager
    def _team_phase_dispatch_guard(self, runner, *, snapshot=None, context=None):
        """Compose the same live valuation check into the existing @2 send fence.

        TrustedTeamRoleRouter invokes `_check_news_dispatch` again from its
        BudgetedModelClient pre-dispatch guard for every provider attempt,
        including fallbacks. Wrapping that existing local hook preserves the
        original router, binding, client, grant and NEWS capability identities;
        the exact prior instance/class lookup is restored in `finally`.
        """
        if context is None:
            context = getattr(self._phase_valuation_run, "context", None)
        phase_guard_active = isinstance(context, dict) and context.get("result") is not None
        gate = getattr(self, "_automatic_permit_gate", None)
        permit_reader = getattr(gate, "current_team_recovery_permit", None)
        recovery_permit = permit_reader() if callable(permit_reader) else None
        recovery_guard_active = recovery_permit is not None
        if not phase_guard_active and not recovery_guard_active:
            yield
            return
        router = getattr(runner, "_role_router", None)
        original = getattr(router, "_check_news_dispatch", None)
        instance_dict = getattr(router, "__dict__", None)
        if not callable(original) or type(instance_dict) is not dict:
            raise ApplicationRuntimeError(
                "TEAM_RUNTIME_BINDING_INVALID",
                "the original per-attempt Team dispatch guard is unavailable",
            )
        had_instance_override = "_check_news_dispatch" in instance_dict
        old_instance_value = instance_dict.get("_check_news_dispatch")

        def validate_then_existing_dispatch_guard():
            try:
                if recovery_guard_active:
                    self._assert_team_recovery_permit_current(recovery_permit)
                    self._assert_emergency_stop_clear()
                if phase_guard_active:
                    self._assert_phase_valuation_current(snapshot, context=context)
            except ApplicationRuntimeError as exc:
                from aq_next.research.team_router import TeamRoleRouterError

                raise TeamRoleRouterError(exc.code) from exc
            return original()

        router._check_news_dispatch = validate_then_existing_dispatch_guard
        try:
            yield
        finally:
            current = getattr(router, "_check_news_dispatch", None)
            if current is not validate_then_existing_dispatch_guard:
                raise ApplicationRuntimeError(
                    "TEAM_RUNTIME_BINDING_CHANGED",
                    "the original per-attempt Team dispatch guard changed during research",
                )
            if had_instance_override:
                router._check_news_dispatch = old_instance_value
            else:
                del router.__dict__["_check_news_dispatch"]

    def phase_valuation_display_context(self, reading):
        """Return only an in-memory result for the explicit local display path."""
        try:
            binding = self._assert_phase_valuation_binding()
            if binding is None:
                return None
            if type(reading) is not ClockReading or reading.lower > reading.upper:
                return {"phase_uncertain": True, "reading": None}
            target_date = reading.lower.astimezone(SHANGHAI).date().isoformat()
            try:
                phase_id = self._phase_route(reading, target_date)
            except ApplicationRuntimeError as exc:
                return ({"phase_uncertain": True, "reading": reading}
                        if exc.code == "CLOCK_PHASE_UNCERTAIN" else None)
            if phase_id not in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}:
                return None
            with self._phase_valuation_display_lock:
                context = self._phase_valuation_display_context
            if not isinstance(context, dict) or context.get("result") is None:
                return {"phase_id": phase_id, "result": None, "reading": reading}
            if context.get("phase_id") != phase_id:
                return {
                    "phase_id": phase_id, "result": None, "reading": reading,
                    "status": "PHASE_VALUATION_BINDING_MISMATCH",
                }
            # Reuse the already-issued result's local owner/snapshot fence.
            # This invokes local generation/revocation validation only; it
            # never asks the phase owner to acquire or refresh evidence.
            try:
                self._assert_phase_valuation_current(context.get("snapshot"), context=context)
            except ApplicationRuntimeError as exc:
                return {
                    "phase_id": phase_id, "result": None, "reading": reading,
                    "status": exc.code,
                }
            return {"phase_id": phase_id, "result": context["result"], "reading": reading}
        except Exception:
            # A local display failure never probes a provider or grants a quote.
            return {"phase_uncertain": True, "reading": reading if type(reading) is ClockReading else None}

    def prepare_qualification_probe_inputs(
        self, snapshot, *, task_id, symbols, expires_at, include_formal_news: bool = False,
    ) -> tuple[ResearchTask, dict, tuple[str, ...]]:
        """Build original v2 research inputs without entering the execution pipeline.

        This is intentionally narrower than ``research_snapshot``: it only
        accepts a snapshot issued by this exact Runtime. When qualification
        requires formal NEWS, bind its references before constructing the task.
        The market strategy uses the same sanitized position evidence as a
        scheduled decision. This entry does not dispatch a model or write an
        execution artifact. The bound NTP clock's non-refreshing commit read
        supplies the local trusted interval, so this seam cannot perform a
        clock network probe.
        """
        if type(self) is not ApplicationRuntime:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_RUNTIME_TYPE_INVALID",
                "qualification inputs require the exact Paper application runtime",
            )
        if self._mode != "PAPER" or self._decision_schema_version != 2:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_RUNTIME_SCOPE_INVALID",
                "qualification inputs require Paper decision schema v2",
            )
        if (
            type(task_id) is not str or not task_id or task_id != task_id.strip()
            or len(task_id) > 128 or any(ord(char) < 0x20 for char in task_id)
        ):
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_TASK_ID_INVALID", "qualification task identity is invalid",
            )
        if (
            type(symbols) is not tuple or not symbols or len(symbols) > 128
            or any(type(symbol) is not str or not symbol or len(symbol) > 64 for symbol in symbols)
            or len({symbol.upper() for symbol in symbols}) != len(symbols)
        ):
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_TASK_SCOPE_INVALID", "qualification symbol scope is invalid",
            )
        if type(expires_at) is not datetime or expires_at.tzinfo is None or expires_at.utcoffset() is None:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_TASK_EXPIRY_INVALID", "qualification expiry must be timezone-aware",
            )
        if type(snapshot) is not Snapshot:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_SNAPSHOT_TYPE_INVALID", "qualification requires an exact Snapshot",
            )

        self._verify_issued_snapshot(snapshot)
        if snapshot.source.origin is not SourceOrigin.OBSERVED_FREE:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_SNAPSHOT_ORIGIN_INVALID",
                "qualification requires an owner-issued observed-free snapshot",
            )
        if snapshot.status is not SnapshotStatus.READY and not snapshot.research_eligible:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_SNAPSHOT_BLOCKED", "qualification snapshot is not research eligible",
            )

        from aq_next.paper_runtime_resources import WindowsNtpClock

        clock = getattr(self._ledger, "clock", None)
        if type(clock) is not WindowsNtpClock:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_TRUSTED_CLOCK_NOT_READY",
                "qualification requires the original trusted clock",
            )
        try:
            reading = clock.commit_reading()
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_TRUSTED_CLOCK_NOT_READY",
                "qualification clock sample is unavailable",
            ) from exc
        if (
            type(reading) is not ClockReading or reading.origin != clock.provider_id
            or reading.lower.tzinfo is None or reading.lower.utcoffset() is None
            or reading.upper.tzinfo is None or reading.upper.utcoffset() is None
            or reading.lower > reading.upper
        ):
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_TRUSTED_CLOCK_INVALID",
                "qualification clock interval is invalid",
            )

        expiry = _instant(expires_at, "expires_at")
        if (
            snapshot.knowledge_cutoff.tzinfo is None
            or snapshot.knowledge_cutoff.utcoffset() is None
            or snapshot.snapshot_at.tzinfo is None
            or snapshot.snapshot_at.utcoffset() is None
            or snapshot.knowledge_cutoff > snapshot.snapshot_at
            or snapshot.snapshot_at > reading.lower
            or expiry <= reading.upper
        ):
            raise ApplicationRuntimeError(
                "PAPER_QUALIFICATION_SNAPSHOT_TIME_INVALID",
                "snapshot and expiry do not fit the trusted time interval",
            )

        from aq_next.research.team_binding import MARKET_PAPER_EVIDENCE_KINDS, MARKET_PAPER_STRATEGY

        instrument_ids = self._instrument_ids(snapshot, symbols)
        evidence, evidence_refs = self._evidence(snapshot, instrument_ids)
        if self._strategy_version == MARKET_PAPER_STRATEGY:
            entries = [entry for entry in evidence["entries"] if entry["kind"] in MARKET_PAPER_EVIDENCE_KINDS]
            evidence = {**evidence, "entries": entries}
            evidence_refs = tuple(entry["evidence_ref"] for entry in entries)
            if self._daily_research_spec is None:
                raise ApplicationRuntimeError(
                    "PAPER_QUALIFICATION_RUNTIME_SCOPE_INVALID",
                    "market qualification requires a bound daily Paper configuration",
                )
            positions, position_refs = self._position_evidence(
                snapshot, instrument_ids, now=reading.lower, reading=reading,
            )
            evidence["entries"].extend(positions)
            evidence_refs += position_refs
        elif include_formal_news:
            evidence, evidence_refs = self._append_formal_news_evidence(
                snapshot, instrument_ids, evidence, evidence_refs,
            )
        task = ResearchTask(
            task_id, self._snapshot_ref(snapshot), self._strategy_version, instrument_ids,
            evidence_refs, reading.lower.isoformat(), expiry.isoformat(),
            snapshot.source.origin.value, 2,
        )
        return task, evidence, evidence_refs

    def _synchronize_session_metadata_after_policy_binding(
        self,
        *,
        profile_lease,
        prior_metadata,
        prior_ledger_state,
        control_key,
        control_receipt,
        policy_id,
        policy_binding,
        calendar_id,
        calendar_days,
    ) -> dict:
        """Refresh only the runtime cache after the original Session BIND receipt.

        ``PaperSessionStore.record_control`` re-anchors the persisted session
        metadata after a policy/calendar bind.  Keep that store as the sole
        writer; this method only verifies its exact result and then replaces
        this Runtime's in-memory copy.  Every metadata field except the two
        ledger-binding digests must remain byte-for-value equivalent.
        """
        from aq_next.paper_session import PaperSessionStore, _ledger_binding
        from aq_next.persistence.profile_lease import ProfileLease

        def refuse(code: str, detail: str):
            raise ApplicationRuntimeError(code, detail)

        if type(self) is not ApplicationRuntime or self._mode != "PAPER":
            refuse("PAPER_SESSION_BINDING_SYNC_RUNTIME_INVALID", "exact Paper runtime is required")
        if (
            type(profile_lease) is not ProfileLease
            or type(prior_metadata) is not dict
            or prior_metadata is not self._session_metadata
            or type(prior_ledger_state) is not dict
            or type(control_key) is not str or not control_key
            or type(control_receipt) is not dict
            or type(policy_id) is not str or not policy_id
            or type(policy_binding) is not str or not policy_binding
            or type(calendar_id) is not str or not calendar_id
            or type(calendar_days) is not tuple
            or not calendar_days
            or any(type(day) is not str or not day for day in calendar_days)
        ):
            refuse("PAPER_SESSION_BINDING_SYNC_INPUT_INVALID", "binding inputs are not owner issued")

        store = self._session_store
        owner = self._session_metadata_owner
        if (
            type(store) is not PaperSessionStore
            or type(owner) is not tuple or len(owner) != 4
            or store is not owner[0]
            or profile_lease is not owner[1]
            or store.profile_dir != owner[2]
            or store._configuration_digest != owner[3]
            or store._profile_lease is not profile_lease
            or prior_metadata is None
        ):
            refuse("PAPER_SESSION_BINDING_SYNC_OWNER_MISMATCH", "session and lease owner differ")
        try:
            profile_lease.assert_owner()
            runtime_root = self._profile_dir.resolve(strict=True)
            if (
                store.profile_dir.resolve(strict=True) != runtime_root
                or profile_lease.profile_root.resolve(strict=True) != runtime_root
            ):
                refuse("PAPER_SESSION_BINDING_SYNC_ROOT_MISMATCH", "runtime, session, and lease roots differ")

            prior_payload = dict(prior_metadata)
            prior_binding_hash = prior_payload.pop("binding_hash", None)
            prior_encoded = json.dumps(
                prior_payload, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
            if (
                type(prior_binding_hash) is not str
                or hashlib.sha256(prior_encoded.encode("utf-8")).hexdigest() != prior_binding_hash
                or prior_metadata.get("ledger_binding_hash") != _ledger_binding(prior_ledger_state)
            ):
                refuse("PAPER_SESSION_BINDING_SYNC_PRIOR_INVALID", "cached session does not match the pre-bind ledger")

            state_before = dict(prior_ledger_state)
            state_after = self._ledger.snapshot()
            if type(state_after) is not dict:
                refuse("PAPER_SESSION_BINDING_SYNC_LEDGER_INVALID", "current ledger snapshot is unavailable")
            comparable_before = dict(state_before)
            comparable_after = dict(state_after)
            for field in ("version", "policy_bindings", "calendar_bindings"):
                comparable_before.pop(field, None)
                comparable_after.pop(field, None)
            if comparable_before != comparable_after:
                refuse("PAPER_SESSION_BINDING_SYNC_LEDGER_CHANGED", "ledger changed outside the policy/calendar binding")
            if (
                state_after.get("origin") != "PAPER_DEFAULT"
                or state_after.get("policy_bindings", {}).get(policy_id) != policy_binding
                or state_after.get("calendar_bindings", {}).get(calendar_id) != list(calendar_days)
            ):
                refuse("PAPER_SESSION_BINDING_SYNC_BINDING_INVALID", "ledger does not contain the requested binding")

            jobs_path = self._coordinator.jobs_path
            with store._record_lock:
                current = store.verify_context(
                    ledger_state=state_after,
                    strategy_version=self._strategy_version,
                    jobs_path=jobs_path,
                )
                persisted_receipt = store.load_control_receipt(
                    action="BIND_EXECUTION_POLICY", control_key=control_key,
                )
                current_after_receipt = store.verify_context(
                    ledger_state=state_after,
                    strategy_version=self._strategy_version,
                    jobs_path=jobs_path,
                )
            if current != current_after_receipt:
                refuse("PAPER_SESSION_BINDING_SYNC_RACE", "session changed during verification")
            if (
                type(persisted_receipt) is not dict
                or persisted_receipt != control_receipt
                or persisted_receipt.get("status") != "BOUND"
                or persisted_receipt.get("policy_id") != policy_id
                or persisted_receipt.get("calendar_id") != calendar_id
                or type(persisted_receipt.get("version")) is not int
                or not 0 <= persisted_receipt["version"] <= state_after["version"]
            ):
                refuse("PAPER_SESSION_BINDING_SYNC_RECEIPT_INVALID", "original BIND receipt is unavailable")

            allowed_changes = {"ledger_binding_hash", "binding_hash"}
            if (
                type(current) is not dict
                or set(current) != set(prior_metadata)
                or {key: value for key, value in current.items() if key not in allowed_changes}
                != {key: value for key, value in prior_metadata.items() if key not in allowed_changes}
            ):
                refuse("PAPER_SESSION_BINDING_SYNC_METADATA_CHANGED", "non-binding session metadata changed")
            if (
                current.get("ledger_binding_hash") != _ledger_binding(state_after)
                or current.get("broker_capability") is not False
                or current.get("live_capability") is not False
                or current.get("configuration_digest") != prior_metadata.get("configuration_digest")
                or current.get("session_id") != prior_metadata.get("session_id")
            ):
                refuse("PAPER_SESSION_BINDING_SYNC_METADATA_INVALID", "current session identity is inconsistent")
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PAPER_SESSION_BINDING_SYNC_UNAVAILABLE",
                "the original Session binding could not be reverified",
            ) from exc

        # Assignment is deliberately last. This helper has no Session/Ledger
        # write path and cannot manufacture a new persisted identity.
        self._session_metadata = dict(current)
        return dict(current)

    def _prepare_team_v2_context(
        self, task, evidence: dict, evidence_refs: tuple[str, ...],
        *, preset_activation_binding: Mapping[str, Any] | None = None,
        personal_research_context=None, current_vintage_guard=None,
    ):
        """Prepare, validate, and durably bind one @2 run before model dispatch."""
        from aq_next.contracts import digest
        from aq_next.providers.budgeted import BudgetKind
        from aq_next.research.team import ROLE_SPEC_VERSION, ResearchTeamRunner
        from aq_next.research.team_binding import (
            BINDING_SCHEMA_ID_V3,
            MARKET_PAPER_STRATEGY,
            build_activated_team_binding,
            validate_team_binding,
        )
        from aq_next.research.team_runtime import (
            PaperTeamRunContext,
            PaperTeamRuntimeError,
            expected_team_run_id,
            require_profile_team_store,
            trusted_runtime_identity,
        )

        if self._mode != "PAPER" or getattr(task, "decision_schema_version", 1) != 2:
            raise ApplicationRuntimeError("TEAM_RUNTIME_SCOPE_INVALID", "@2 team is Paper v2 only")
        if self._team_runner_factory is None or self._team_record_store is None:
            raise ApplicationRuntimeError("TEAM_RUNTIME_FACTORY_REQUIRED", "@2 team factory is not configured")
        if self._session_store is None or self._session_metadata is None:
            raise ApplicationRuntimeError("TEAM_RUNTIME_SESSION_REQUIRED", "@2 requires a verified Paper session")
        try:
            meta = self._session_store.verify_context(
                ledger_state=self._ledger.snapshot(), strategy_version=self._strategy_version,
                jobs_path=self._coordinator.jobs_path,
            )
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_SESSION_INVALID", "Paper session context is not verified") from exc
        if meta != self._session_metadata:
            raise ApplicationRuntimeError("TEAM_RUNTIME_SESSION_CHANGED", "Paper session identity changed")
        try:
            runtime_identity = trusted_runtime_identity(meta)
        except PaperTeamRuntimeError as exc:
            raise ApplicationRuntimeError(exc.args[0], "Paper session identity is incomplete") from exc

        try:
            grant_identity = self._budget_client.usage_grant_identity
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_MODEL_GRANT_INVALID", "MODEL grant identity is unavailable") from exc
        if (
            not isinstance(grant_identity, tuple) or len(grant_identity) != 4
            or not isinstance(grant_identity[0], str) or not grant_identity[0]
            or type(grant_identity[1]) is not int or grant_identity[1] < 1
            or not isinstance(grant_identity[2], str) or grant_identity[2] != meta["account_id"]
            or grant_identity[3] is not BudgetKind.MODEL
        ):
            raise ApplicationRuntimeError("TEAM_RUNTIME_MODEL_GRANT_INVALID", "only this account's MODEL grant is allowed")
        active_check = getattr(self._budget_client, "assert_usage_grant_active", None)
        if not callable(active_check):
            raise ApplicationRuntimeError("TEAM_RUNTIME_MODEL_GRANT_INVALID", "MODEL grant activity cannot be verified")
        try:
            active_check()
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_MODEL_GRANT_INACTIVE", "MODEL grant is not active") from exc

        store = require_profile_team_store(self._team_record_store, str(self._profile_dir))
        run_id = expected_team_run_id(task)
        try:
            # A prior binding or START is a durable dispatch boundary.  A
            # restart never retries this task under the same logical ids.
            if (store.get_binding(run_id) is not None
                    or any(row.get("request", {}).get("run_id") == run_id for row in store.list_requests(run_id))
                    or any(row.get("run_id") == run_id for row in store.list_roles(run_id))
                    or any(row.get("run_id") == run_id for row in store.list_runs())):
                raise ApplicationRuntimeError("TEAM_RUNTIME_TASK_ALREADY_JOURNALED", "task/run already has immutable team history")
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_STORE_INVALID", "existing team history could not be verified") from exc

        import copy

        if personal_research_context is not None:
            from aq_next._paper_model_qualification import require_personal_research_task_permit

            require_personal_research_task_permit(
                personal_research_context, task=task, evidence=evidence,
                evidence_refs=evidence_refs, runtime=self, factory=self._team_runner_factory,
            )
        from aq_next.research.team_factory import PaperTeamRunnerFactory

        activation_kwargs = {}
        if preset_activation_binding is not None and type(self._team_runner_factory) is PaperTeamRunnerFactory:
            activation_kwargs["preset_activation_binding"] = preset_activation_binding
        try:
            context = self._team_runner_factory.prepare(
                task, copy.deepcopy(evidence), tuple(evidence_refs),
                trusted_runtime_identity=dict(runtime_identity),
                model_grant_identity=grant_identity,
                **activation_kwargs,
                **({"current_vintage_guard": current_vintage_guard} if current_vintage_guard is not None else {}),
                **({"personal_research_context": personal_research_context}
                   if personal_research_context is not None else {}),
            )
        except Exception as exc:
            from aq_next.research.team_factory import PaperTeamFactoryError

            code = getattr(exc, "code", None)
            if current_vintage_guard is not None and code == "CURRENT_VINTAGE_ROUTE_NOT_READY":
                raise ApplicationRuntimeError(code, "current-vintage model route unavailable") from None
            if (type(exc) is PaperTeamFactoryError and type(code) is str
                    and re.fullmatch(r"(?:DISCLOSURE|NEWS_DISPATCH)_[A-Z0-9_]{1,100}", code)):
                # Preserve only the original source owner's safe code. Neither
                # provider text nor paths belong in the scheduler's journal.
                raise ApplicationRuntimeError(code, "team source capability unavailable") from None
            raise ApplicationRuntimeError("TEAM_RUNTIME_FACTORY_FAILED", "per-task team binding could not be prepared") from exc
        if type(context) is not PaperTeamRunContext:
            raise ApplicationRuntimeError("TEAM_RUNTIME_CONTEXT_INVALID", "factory returned an invalid task context")
        if preset_activation_binding is not None:
            try:
                activated_binding = build_activated_team_binding(
                    context.binding, task_id=task.task_id, activation=preset_activation_binding,
                )
                if type(self._team_runner_factory) is PaperTeamRunnerFactory:
                    if dict(context.binding) != activated_binding:
                        raise ValueError("factory did not bind the activation before its consumers")
                else:
                    context = replace(context, binding=activated_binding)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "TEAM_RUNTIME_BINDING_INVALID",
                    "preset activation could not be added to the Team binding",
                ) from exc
        try:
            binding = validate_team_binding(context.binding)
            require_profile_team_store(context.record_store, str(self._profile_dir))
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_BINDING_INVALID", "factory binding or store is invalid") from exc
        if context.record_store is not store:
            raise ApplicationRuntimeError("TEAM_RUNTIME_STORE_MISMATCH", "factory did not reuse the original profile store")
        if type(context.runner) is not ResearchTeamRunner:
            raise ApplicationRuntimeError("TEAM_RUNTIME_RUNNER_INVALID", "factory must return the frozen Team runner")
        router = getattr(context.runner, "_role_router", None)
        if (
            context.runner.role_spec_version != ROLE_SPEC_VERSION
            or context.runner.record_store is not store
            or getattr(router, "record_store", None) is not store
            or not callable(getattr(router, "preflight", None))
            or not callable(getattr(router, "complete_role", None))
        ):
            raise ApplicationRuntimeError("TEAM_RUNTIME_RUNNER_BINDING_INVALID", "runner/router do not share the original store")
        from aq_next.research.team_factory import PaperTeamRunnerFactory
        if type(self._team_runner_factory) is PaperTeamRunnerFactory:
            from aq_next.data.equity_disclosures import (
                EquityDisclosureProviderRegistry,
                QualifiedNewsDispatchCapability,
            )
            from aq_next.research.team_router import TrustedTeamRoleRouter

            news_capability = context.runner.news_dispatch_capability
            news_registry = self._team_runner_factory.disclosure_registry
            market_paper = task.strategy_version == MARKET_PAPER_STRATEGY
            if (type(router) is not TrustedTeamRoleRouter
                    or router.news_dispatch_capability is not news_capability
                    or (market_paper and news_capability is not None)
                    or (not market_paper and (
                        type(news_registry) is not EquityDisclosureProviderRegistry
                        or type(news_capability) is not QualifiedNewsDispatchCapability
                        or news_capability.registry is not news_registry
                    ))):
                raise ApplicationRuntimeError(
                    "TEAM_RUNTIME_NEWS_CAPABILITY_INVALID",
                    "formal @2 factory/router must share the exact registered NEWS capability",
                )
        if not callable(context.clock_reading):
            raise ApplicationRuntimeError("TEAM_RUNTIME_CLOCK_INVALID", "trusted completion clock is unavailable")
        binding_reading = context.binding_reading
        if type(binding_reading) is not ClockReading:
            raise ApplicationRuntimeError("TEAM_RUNTIME_CLOCK_INVALID", "binding clock must be a bounded ClockReading")
        try:
            task_start = _instant(task.created_at, "task.created_at")
            task_expiry = _instant(task.expires_at, "task.expires_at")
            binding_lower = _instant(binding_reading.lower, "binding_clock.lower")
            binding_upper = _instant(binding_reading.upper, "binding_clock.upper")
            binding_created = _instant(binding.get("created_at"), "binding.created_at")
            binding_expiry = _instant(binding.get("expires_at"), "binding.expires_at")
        except ApplicationRuntimeError as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_CLOCK_INVALID", "task/binding clock interval is invalid") from exc
        if (
            not task_start <= binding_lower <= binding_upper < task_expiry
            or binding.get("created_at") != binding_lower.isoformat()
            or binding_created != binding_lower
            or binding_expiry != task_expiry
            or binding.get("expires_at") != task.expires_at
        ):
            raise ApplicationRuntimeError("TEAM_RUNTIME_TIME_BINDING_INVALID", "binding is outside the task interval")
        expected_usage = {
            "grant_id": grant_identity[0], "version": grant_identity[1], "account_id": grant_identity[2],
        }
        if (
            binding.get("run_id") != run_id
            or binding.get("task_id") != task.task_id
            or binding.get("task_payload_digest") != digest(research_task_payload(task))
            or binding.get("snapshot_id") != task.snapshot_id
            or binding.get("snapshot_hash") != evidence.get("snapshot_hash")
            or binding.get("evidence_digest") != digest(evidence)
            or binding.get("strategy_version") != task.strategy_version
            or binding.get("role_spec_version") != ROLE_SPEC_VERSION
            or binding.get("account_id") != runtime_identity["account_id"]
            or binding.get("profile_id") != runtime_identity["profile_id"]
            or binding.get("account_profile_binding_id") != runtime_identity["account_profile_binding_id"]
            or binding.get("usage_grant") != expected_usage
        ):
            raise ApplicationRuntimeError("TEAM_RUNTIME_BINDING_MISMATCH", "binding does not match task/session/grant")
        if preset_activation_binding is not None and (
            binding.get("schema_id") != BINDING_SCHEMA_ID_V3
            or binding.get("scheduler_task_key") != task.task_id
            or binding.get("activation_task_key")
            != preset_activation_binding["activation_task_key"]
            or binding.get("activation_generation")
            != preset_activation_binding["activation_generation"]
            or binding.get("preset_id")
            != preset_activation_binding["preset_ref"]["preset_id"]
            or binding.get("preset_version")
            != str(preset_activation_binding["preset_ref"]["version"])
            or binding.get("preset_digest") != preset_activation_binding["preset_digest"]
            or binding.get("configuration_digest")
            != preset_activation_binding["configuration_digest"]
        ):
            raise ApplicationRuntimeError(
                "TEAM_RUNTIME_BINDING_MISMATCH",
                "Team binding does not match the Scheduler preset activation",
            )
        try:
            store.put_binding(binding)
            persisted = store.get_binding(run_id)
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_BINDING_NOT_DURABLE", "binding could not be durably verified") from exc
        if persisted != binding:
            raise ApplicationRuntimeError("TEAM_RUNTIME_BINDING_NOT_DURABLE", "persisted binding differs")
        if personal_research_context is not None:
            personal_research_context.bind_prepared_context(context, binding)

        readings = [binding_reading]

        def completion_clock() -> str:
            try:
                reading = context.clock_reading()
            except Exception as exc:
                raise ResearchFailure("COMPLETION_CLOCK_NOT_READY") from exc
            if type(reading) is not ClockReading:
                raise ResearchFailure("COMPLETION_CLOCK_INVALID")
            previous = readings[-1]
            try:
                lower = _instant(reading.lower, "completion_clock.lower")
                upper = _instant(reading.upper, "completion_clock.upper")
            except ApplicationRuntimeError as exc:
                raise ResearchFailure("COMPLETION_CLOCK_INVALID") from exc
            if (
                lower > upper or lower < previous.lower or upper < previous.upper
                or lower < binding_lower or upper >= task_expiry or upper >= binding_expiry
            ):
                raise ResearchFailure("COMPLETION_CLOCK_OUTSIDE_BINDING")
            readings.append(reading)
            return upper.isoformat()

        return context, binding, runtime_identity, binding_upper.isoformat(), completion_clock, readings

    @_paper_operation
    def current_vintage_research(
        self, application, *, command_key, account_id, configuration_digest,
        instrument_id, market_day, snapshot_hash, knowledge_cutoff,
    ):
        """Run the bound team's limited branch without minting an execution result."""
        from aq_next.data.equity_disclosures import (
            DISCLOSURE_RESOLUTION_SCHEMA, DisclosureCoverageResolution,
            build_runtime_news_resolution_entry,
        )
        from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition
        from aq_next.data.paper_market_data import canonical_instrument_identity
        from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT
        from aq_next.providers.budgeted import ModelLocation
        from aq_next.research.team import ResearchTeamError
        from aq_next.research.team_factory import PaperTeamRunnerFactory

        def reject(code):
            raise ApplicationRuntimeError(code, code)

        spec, gate = application._spec, application._intervention_gate
        resources = application._runtime_qualification_resources
        if (application._runtime is not self or spec.account_id != account_id
                or spec.account_configuration_digest != configuration_digest):
            reject("CURRENT_VINTAGE_ACCOUNT_MISMATCH")
        if (spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
                or resources is None or resources.personal_research_dispatch_guard is None
                or type(self._team_runner_factory) is not PaperTeamRunnerFactory
                or resources.research_team_runner_factory is not self._team_runner_factory):
            reject("CURRENT_VINTAGE_OWNER_NOT_READY")
        try:
            selected = date.fromisoformat(market_day)
            instrument = canonical_instrument_identity(instrument_id)
            cutoff = datetime.fromisoformat(knowledge_cutoff)
        except (TypeError, ValueError):
            reject("CURRENT_VINTAGE_REQUEST_INVALID")
        if (selected.isoformat() != market_day or cutoff.tzinfo is None or cutoff.utcoffset() is None
                or selected > cutoff.astimezone(SHANGHAI).date()
                or re.fullmatch(r"[0-9a-f]{64}", snapshot_hash) is None):
            reject("CURRENT_VINTAGE_REQUEST_INVALID")
        pool = {canonical_instrument_identity(symbol) for symbol in spec.symbols}
        excluded = {canonical_instrument_identity(symbol) for symbol in spec.exclude_symbols}
        if instrument not in pool - excluded:
            reject("CURRENT_VINTAGE_OUTSIDE_ACCOUNT_POOL")
        requested = (instrument,)
        cutoff = cutoff.astimezone(SHANGHAI)

        # The key belongs to this account. A different date/source/configuration
        # with that key is a conflict, even across process restarts.
        prefix = "CURRENT-VINTAGE-" + hashlib.sha256(canonical([account_id, command_key]).encode()).hexdigest() + "-"
        selection = [configuration_digest, instrument, market_day, snapshot_hash, cutoff.isoformat()]
        task_id = prefix + hashlib.sha256(canonical(selection).encode()).hexdigest()
        store = self._team_record_store

        def report(binding, error=None):
            run_id = binding["run_id"]
            run = store.get_run(run_id)
            if run and (run["mode"] != "CURRENT_VINTAGE_RESEARCH" or run["result_id"] is not None
                        or run["intent_actions"]):
                reject("CURRENT_VINTAGE_RESULT_INVALID")
            roles = store.list_roles(run_id)
            requests = store.list_requests(run_id)
            return {
                "schema": "AQN-CURRENT-VINTAGE-RESEARCH/1", "mode": "CURRENT_VINTAGE_RESEARCH",
                "state": run["status"] if run else "NOT_COMPLETED", "reason_code": error or (run or {}).get("error"),
                "account_id": account_id, "configuration_digest": configuration_digest,
                "strategy_version": self._strategy_version, "policy_id": spec.policy.policy_id,
                "policy_digest": hashlib.sha256(canonical(spec.policy.manifest()).encode()).hexdigest(),
                "market_day": market_day, "knowledge_cutoff": cutoff.isoformat(), "snapshot_hash": snapshot_hash,
                "run_id": run_id, "task_id": task_id, "role_views": roles,
                "request_ids": [row["request"]["request_id"] for row in requests],
                "usage": (run or {}).get("total_usage"),
                "trade_eligible": False, "hold_eligible": False, "intents": [], "orders_created": 0,
            }

        with gate.advisory_model_call() as admitted:
            if not admitted:
                reject("CURRENT_VINTAGE_BUSY")
            existing = [row for row in store.list_bindings() if row["task_id"].startswith(prefix)]
            if existing:
                if len(existing) != 1 or existing[0]["task_id"] != task_id:
                    reject("CURRENT_VINTAGE_COMMAND_CONFLICT")
                run = store.get_run(existing[0]["run_id"])
                return report(existing[0], None if run else "CURRENT_VINTAGE_OUTCOME_UNCERTAIN")
            with application._lock:
                if application._source_refresh_running or application._source_refresh_dispatch_claimed:
                    reject("CURRENT_VINTAGE_SOURCE_BUSY")
                _, market = resources._assert_analysis_snapshot_host(
                    application=application, profile_lease=self.profile_lease, instrument_ids=requested,
                )
            epoch = gate.observation_epoch()
            before = self._ledger.snapshot()
            plan = application._scheduler.status()
            plan_state = plan["plan_state"]
            if plan_state not in {"ACTIVE", "PAUSED", "STOPPED"}:
                reject("CURRENT_VINTAGE_CONTROL_CHANGED")
            if plan_state == "ACTIVE":
                next_slot = plan.get("next_run_at")
                if next_slot is None or datetime.fromisoformat(next_slot) <= market._reading().upper + timedelta(minutes=10):
                    reject("CURRENT_VINTAGE_SCHEDULE_SLOT_RESERVED")

            def current():
                self.profile_lease.assert_owner()
                self._assert_emergency_stop_clear()
                if (type(epoch) is not int or not gate.observation_is_current(epoch)
                        or application._closed or application._closing or application._close_research_quiesced
                        or application._runtime is not self or application._runtime_qualification_resources is not resources
                        or application._spec.account_configuration_digest != configuration_digest
                        or application._spec.policy is not spec.policy
                        or application._scheduler.status()["plan_state"] != plan_state
                        or self._ledger.snapshot()["version"] != before["version"]):
                    reject("CURRENT_VINTAGE_CONTROL_CHANGED")
                resources.personal_research_policy_assert_current()

            current()
            try:
                snapshot = self._snapshot_store.load_imported_snapshot(snapshot_hash, knowledge_cutoff=cutoff)
                receipt = validate_daily_snapshot_acquisition(market, snapshot, instrument_ids=requested)
                issued = receipt._issued_snapshot()
                if type(issued) is not Snapshot or issued.knowledge_cutoff != cutoff:
                    reject("CURRENT_VINTAGE_CUTOFF_INVALID")
                self._verify_issued_snapshot(issued)
            except ApplicationRuntimeError:
                raise
            except (ValueError, RuntimeError, OSError) as exc:
                raise ApplicationRuntimeError("CURRENT_VINTAGE_SOURCE_NOT_VERIFIED", str(exc)) from exc
            if snapshot.snapshot_at > cutoff or cutoff != snapshot.knowledge_cutoff or cutoff > market._reading().lower:
                reject("CURRENT_VINTAGE_CUTOFF_INVALID")
            # Model registry selects only the requested day's market fields.
            # A bar publication label is never a substitute for this receipt.
            # The recorded use follows the actually bound client, so a cloud
            # route consumes the same fields under REMOTE_MODEL_INPUT instead of
            # being refused for not being local.
            selections = self._personal_model_input_selections(snapshot, requested)
            client = getattr(self, "_budget_client", None)
            model_uses = (
                (LOCAL_MODEL_INPUT,)
                if getattr(client, "model_location", None) is ModelLocation.LOCAL
                else (REMOTE_MODEL_INPUT,)
            )
            resolution = resources.snapshot_model_input_registry.resolve(
                application=application, snapshot_id=snapshot.snapshot_id, content_hash=snapshot_hash,
                knowledge_cutoff=cutoff, snapshot_knowledge_cutoff=cutoff, selections=selections,
                required_uses=model_uses, max_records_per_field=1, market_day=selected,
            )
            payload = resolution.as_dict()
            if (resolution.capability is None or not any(
                field["domain"] == "MARKET" and field["field"] == "close" and field["status"] == "AVAILABLE"
                for field in payload["fields"]
            )):
                reject("CURRENT_VINTAGE_MARKET_EVIDENCE_MISSING")

            def guard():
                current()
                resolution.capability.revalidate_for_dispatch(payload=payload, required_uses=model_uses)

            evidence, refs = self._personal_snapshot_evidence(snapshot, requested, resolution)
            evidence["entries"][0]["value"]["current_vintage_research"] = {
                "market_day": market_day, "actual_knowledge_cutoff": cutoff.isoformat(),
                "strategy_version": self._strategy_version, "configuration_digest": configuration_digest,
                "max_cash_fraction": spec.policy.max_cash_fraction,
                "max_position_quantity": spec.policy.rule_for_instrument(instrument).max_position,
                "historical_position_state": "UNKNOWN", "execution_authority": False,
            }
            # No qualified historical announcement coverage was supplied by this
            # job. Use the original missing resolution contract, never NO_EVENT.
            news = build_runtime_news_resolution_entry(snapshot_hash, DisclosureCoverageResolution(
                DISCLOSURE_RESOLUTION_SCHEMA, "COVERAGE_GAP", instrument, cutoff.isoformat(),
                None, None, "CURRENT_VINTAGE_NEWS_COVERAGE_NOT_BOUND",
                ("No qualified historical disclosure coverage is attached to this research day.",),
            ))
            evidence["entries"].append(news)
            reading = market._reading()
            task = ResearchTask(task_id, self._snapshot_ref(snapshot), self._strategy_version, requested,
                                (*refs, news["evidence_ref"]), reading.lower.isoformat(),
                                (reading.upper + timedelta(minutes=8)).isoformat(), snapshot.source.origin.value, 2)
            context, binding, _, now, completion_clock, _ = self._prepare_team_v2_context(
                task, evidence, task.evidence_refs, current_vintage_guard=guard,
            )
            try:
                result = context.runner.run(
                    task=task, evidence=evidence, evidence_refs=task.evidence_refs,
                    complete=None, now=now, completion_clock=completion_clock,
                    local_projection=self._team_v2_reference_projection, team_binding=binding,
                )
                guard()
            except (ResearchTeamError, ResearchFailure) as exc:
                return report(binding, getattr(exc, "code", None) or "CURRENT_VINTAGE_RESEARCH_FAILED")
            if result.intents or result.run_record.result_id is not None or result.run_record.status != "LIMITED_ANALYSIS":
                reject("CURRENT_VINTAGE_RESULT_INVALID")
            return report(binding)

    def team_reference_for_result(self, result_id: str) -> tuple[str, str] | None:
        """Resolve a Session-bound @2 team reference without network or mutation."""
        if self._session_store is None or self._session_metadata is None:
            return None
        if not isinstance(result_id, str) or not result_id:
            raise ApplicationRuntimeError("TEAM_RUNTIME_RESULT_REFERENCE_INVALID", "result id is invalid")
        try:
            meta, rows = self._session_store.load()
            if meta != self._session_metadata:
                raise ValueError("session changed")
            row = next((item for item in rows if item[0] == "research:" + result_id and item[1] == "RESEARCH"), None)
            if row is None:
                return None
            key, _kind, body, binding_hash, _seq = row
            binding = body.get("binding")
            if type(binding) is not dict:
                raise ValueError("binding missing")
            result, fingerprint = self._decode_persisted_research(meta, body, binding, binding_hash)
            if (key != "research:" + result.result_id or result.result_id != result_id
                    or self._issued_results.get(result_id) != fingerprint):
                raise ValueError("result is not issued by this runtime")
            if result.team_run_id is None:
                if result.team_binding_hash is not None:
                    raise ValueError("unpaired team reference")
                return None
            return result.team_run_id, result.team_binding_hash
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError("TEAM_RUNTIME_RESULT_REFERENCE_INVALID", "research/team reference failed verification") from exc

    def _verify_snapshot_binding(self, binding: dict) -> None:
        self._assert_snapshot_store_binding()
        cutoff = _instant(binding.get("snapshot_cutoff"), "snapshot_cutoff")
        restored = self._snapshot_store.load_imported_snapshot(
            binding.get("snapshot_content_hash"), knowledge_cutoff=cutoff,
        )
        try:
            expected_origin = SourceOrigin(binding.get("snapshot_origin"))
        except (TypeError, ValueError) as exc:
            raise ApplicationRuntimeError(
                "PAPER_SESSION_RECOVERY_FAILED", "persisted snapshot origin is invalid"
            ) from exc
        restored_ref = (
            f"{restored.snapshot_id}:{restored.revision_id}:"
            + _fingerprint({
                "content_hash": restored.content_hash,
                "knowledge_cutoff": restored.knowledge_cutoff,
                "data_origin": expected_origin,
            })
        )
        if (
            restored.snapshot_id != binding.get("snapshot_id")
            or restored.revision_id != binding.get("snapshot_revision_id")
            or restored_ref != binding.get("snapshot_ref")
        ):
            raise ApplicationRuntimeError(
                "PAPER_SESSION_RECOVERY_FAILED", "persisted snapshot binding is unavailable"
            )

    def _refresh_daily_research_readiness(self, spec) -> None:
        """Follow App readiness flags without rebinding any frozen research input."""
        from dataclasses import replace
        from aq_next.paper_application import PaperApplicationSpec

        current = self._daily_research_spec
        if (
            type(spec) is not PaperApplicationSpec or type(current) is not PaperApplicationSpec
            or spec.policy is not current.policy
            or replace(
                spec, model_ready=current.model_ready, real_data_ready=current.real_data_ready,
                trusted_clock_ready=current.trusted_clock_ready, paper_fill_ready=current.paper_fill_ready,
            ) != current
        ):
            raise ApplicationRuntimeError("DAILY_RESEARCH_BINDING_INVALID", "daily research binding is invalid")
        self._daily_research_spec = spec

    def _bind_daily_research_spec(self, spec) -> None:
        """Retain the original assembled daily policy/calendar for research."""
        from aq_next.paper_application import PaperApplicationSpec
        from aq_next.persistence.ledger import daily_open_capability
        try:
            state = self._ledger.snapshot()
            if (
                type(spec) is not PaperApplicationSpec
                or spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
                or self._decision_schema_version != 2
                or spec.account_id != state["account_id"]
                or self._ledger.policies.get(spec.policy.policy_id) is not spec.policy
                or tuple(self._ledger.calendars[spec.calendar_id]) != spec.calendar_days
                or daily_open_capability(spec.policy.manifest()) is None
                or (self._daily_research_spec is not None and self._daily_research_spec != spec)
            ):
                raise ValueError("daily research identity differs from the original runtime")
            if (spec.strategy_version != self._strategy_version
                    or self._session_metadata is not None and self._session_metadata.get(
                        "configuration_digest") != spec.account_configuration_digest):
                # An approved strategy switch keeps the initial account
                # configuration as SOURCE identity. The original Session
                # verifies the current strategy; the saved original CONFIG
                # must still match this immutable source binding.
                from aq_next.paper_account_config import inspect_account_configuration

                self._assert_runtime_active()
                with self.profile_lease.operation():
                    configured = inspect_account_configuration(self.profile_lease.profile_root)
                body = configured.get("configuration")
                if (configured.get("status") != "CONFIGURED" or type(body) is not dict
                        or body.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
                        or body.get("digest") != spec.account_configuration_digest
                        or body.get("account_id") != spec.account_id
                        or body.get("strategy_version") != spec.strategy_version
                        or body.get("calendar_id") != spec.calendar_id
                        or tuple(body.get("schedule", {}).get("trading_days", ())) != spec.calendar_days
                        or canonical(body.get("daily_execution_bundle")) != spec.execution_bundle_json):
                    raise ValueError("original daily account configuration changed")
        except Exception as exc:
            raise ApplicationRuntimeError("DAILY_RESEARCH_BINDING_INVALID", "daily research binding is invalid") from exc
        self._daily_research_spec = spec

    def _personal_task_execution_application(self):
        from aq_next.paper_application import PaperApplication

        selector = getattr(self, "_daily_scope_task_validator", None)
        application = getattr(selector, "__self__", None)
        if type(application) is not PaperApplication or not application._uses_personal_research_tasks():
            return None
        if (getattr(selector, "__func__", None) is not PaperApplication._resolve_daily_scope_task_context
                or application._runtime is not self or application._profile_lease is not self.profile_lease
                or application._scheduler is not self._emergency_control_owner):
            raise ApplicationRuntimeError("PERSONAL_TASK_EXECUTION_OWNER_INVALID", "original task owner changed")
        return application

    def _current_personal_task_execution(self):
        from aq_next.paper_application import PaperApplication

        application = self._personal_task_execution_application()
        return (PaperApplication._current_personal_task_execution_capability(application)
                if application is not None else None)

    def _revalidate_personal_task_execution(self, capability, *, task_id, intent=None):
        from aq_next.paper_application import PaperApplication

        application = self._personal_task_execution_application()
        if application is None or capability is None:
            raise ApplicationRuntimeError("PERSONAL_TASK_EXECUTION_OWNER_INVALID", "original task owner is unavailable")
        return PaperApplication._revalidate_personal_task_execution(
            application, capability, task_id=task_id, intent=intent,
        )

    @contextmanager
    def _daily_research_execution_scope(
        self, configuration, activation, *, task_id, daily_scope_task=None,
    ):
        """Project one original admitted read onto the selected durable scope.

        A caller task is identity data only.  The original bound App selector
        must re-read the persisted task/manifest/clock/scope; this method never
        substitutes caller JSON, a latest scope, Source, READY or order rights.
        """
        holder = self._daily_research_execution
        if getattr(holder, "value", None) is not None:
            raise ApplicationRuntimeError("DAILY_RESEARCH_BINDING_INVALID", "nested daily execution context")
        if configuration is None and daily_scope_task is None:
            yield
            return

        try:
            from aq_next.daily_scope_lineage import DailyScopeVersion
            from aq_next.daily_scope_task import DailyScopeTaskContext
            from aq_next.paper_application import PaperApplication
            from aq_next.paper_scheduler import (
                PaperScheduler,
                ScheduleManifest,
                ScheduledPaperResearch,
            )

            spec = self._daily_research_spec
            if spec is None:
                raise ValueError("daily research root is unavailable")
            self._bind_daily_research_spec(spec)
            selected = None
            approved = None

            if daily_scope_task is not None:
                if (
                    type(task_id) is not str or not task_id
                    or type(daily_scope_task) is not ScheduledPaperResearch
                    or daily_scope_task.task_key != task_id
                ):
                    raise ValueError("daily scope task does not match the requested task")

                validator = getattr(self, "_daily_scope_task_validator", None)
                application = getattr(validator, "__self__", None)
                scheduler = self._emergency_control_owner
                if (
                    not callable(validator)
                    or type(application) is not PaperApplication
                    or getattr(validator, "__func__", None)
                    is not PaperApplication._resolve_daily_scope_task_context
                    or application._runtime is not self
                    or type(scheduler) is not PaperScheduler
                    or application._scheduler is not scheduler
                    or scheduler._profile_lease is not self.profile_lease
                ):
                    # Do not call a foreign or replaced callback to learn
                    # whether it would have accepted the supplied task.
                    raise ValueError("daily scope task owner is unavailable")

                context = validator(daily_scope_task)
                state = self._ledger.snapshot()
                if (
                    type(context) is not DailyScopeTaskContext
                    or type(context.schedule) is not ScheduleManifest
                    or type(context.scope) is not DailyScopeVersion
                    or context.task_key != task_id
                    or context.root_configuration_digest != spec.account_configuration_digest
                    or state.get("account_id") != spec.account_id
                    or context.schedule.daily_scope_binding_json
                    != daily_scope_task.daily_scope_binding_json
                    or context.scope.binding_json != daily_scope_task.daily_scope_binding_json
                    or context.schedule.calendar_id != context.scope.calendar_id
                    or tuple(context.schedule.trading_days)
                    != tuple(context.scope.trading_days)
                ):
                    raise ValueError("daily scope context differs from its original root")

                policy = context.scope.policy
                registered = self._ledger.policies.get(policy.policy_id)
                encoded = canonical(policy.manifest())
                days = self._ledger.calendars.get(context.scope.calendar_id)
                if (
                    registered is not policy
                    or state.get("policy_bindings", {}).get(policy.policy_id) != encoded
                    or tuple(days or ()) != tuple(context.scope.trading_days)
                ):
                    raise ValueError("daily scope policy/calendar is not ledger bound")
                selected = context

            if configuration is not None:
                from aq_next.paper_account_config import _parse_body
                from aq_next.data.paper_daily_source_consumer import (
                    _bound_daily_valuation_policy,
                )

                scheduler = self._emergency_control_owner
                if (
                    spec is None
                    or not isinstance(configuration, Mapping)
                    or type(scheduler) is not PaperScheduler
                    or scheduler._profile_lease is not self.profile_lease
                    or activation is None
                ):
                    raise ValueError("daily preset owners are unavailable")
                binding = _validate_preset_activation_binding(activation, task_key=task_id)
                scheduler.assert_preset_activation_current(binding)
                body = _parse_body((canonical(dict(configuration)) + "\n").encode("utf-8"))
                if (
                    body.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
                    or body.get("digest") != binding.get("configuration_digest")
                    or body.get("account_id") != spec.account_id
                    or body.get("strategy_version") != self._strategy_version
                    or body.get("calendar_id") != spec.calendar_id
                    or tuple(body.get("symbols", ())) != spec.symbols
                    or tuple(body.get("schedule", {}).get("trading_days", ()))
                    != spec.calendar_days
                ):
                    raise ValueError("daily preset configuration differs from its admitted task")
                approved = _bound_daily_valuation_policy(
                    self._ledger, spec.policy, self._ledger.policies.get(body["policy_id"]),
                )
                if (
                    canonical(approved.manifest())
                    != canonical(body["daily_execution_bundle"]["policy_manifest"])
                ):
                    raise ValueError("daily preset policy differs from its original ledger binding")

            if selected is None:
                chosen = approved
            else:
                chosen = selected.scope.policy
                if approved is not None:
                    from aq_next.daily_scope_adoption import (
                        _rebuild_daily_scope_risk_policy,
                    )
                    from aq_next.paper_account_config import _preset_policy_risk_terms

                    if (
                        _preset_policy_risk_terms(approved.manifest())
                        != _preset_policy_risk_terms(chosen.manifest())
                    ):
                        candidate = _rebuild_daily_scope_risk_policy(
                            selected.scope, approved, root_policy=spec.policy,
                        )
                        state = self._ledger.snapshot()
                        registered = self._ledger.policies.get(candidate.policy_id)
                        encoded = canonical(candidate.manifest())
                        if (
                            registered is None
                            or type(registered) is not type(candidate)
                            or canonical(registered.manifest()) != encoded
                            or state.get("policy_bindings", {}).get(candidate.policy_id)
                            != encoded
                        ):
                            # Rebuild only proves a deterministic projection;
                            # it never registers, approves or binds that item.
                            raise ValueError("approved daily scope risk policy is not registered")
                        chosen = registered

            if chosen is None:
                raise ValueError("daily scoped policy is unavailable")
        except Exception as exc:
            raise ApplicationRuntimeError(
                "DAILY_RESEARCH_BINDING_INVALID",
                "the daily scoped execution binding is unavailable",
            ) from exc

        validator = getattr(self, "_daily_scope_task_validator", None)
        application = getattr(validator, "__self__", None)
        qualification_owner = getattr(application, "_runtime_qualification_resources", None)
        original_qualification_owner = getattr(
            qualification_owner, "_runtime_qualification_owner", None,
        )
        personal_execution = self._current_personal_task_execution()
        if personal_execution is not None:
            self._revalidate_personal_task_execution(personal_execution, task_id=task_id)
            if (personal_execution.policy_id != chosen.policy_id
                    or personal_execution.policy_digest != _fingerprint(chosen.manifest())):
                raise ApplicationRuntimeError("PERSONAL_TASK_EXECUTION_BINDING_INVALID", "task execution policy changed")
        holder.value = _DailyResearchScopeHolder(
            policy=chosen,
            trading_days=tuple(selected.scope.trading_days) if selected is not None
            else tuple(spec.calendar_days),
            calendar_id=selected.scope.calendar_id if selected is not None else spec.calendar_id,
            task_id=task_id,
            root_configuration_digest=spec.account_configuration_digest,
            daily_scope_task=daily_scope_task,
            selected_context=selected,
            activation_binding=(dict(activation) if isinstance(activation, Mapping) else None),
            configuration_canonical_json=(
                canonical(dict(configuration)) if isinstance(configuration, Mapping) else None
            ),
            runtime_capability=getattr(application, "_runtime_qualified_capability", None),
            qualification_owner=qualification_owner,
            qualification_generation=getattr(original_qualification_owner, "_generation", None),
            personal_execution_capability=personal_execution,
        )
        try:
            yield
        finally:
            holder.__dict__.clear()

    def _assert_daily_research_scope_current(
        self, holder, *, target_date, policy_id, calendar_id,
        revalidate_sources: bool,
    ) -> None:
        """Reprove the selected durable task before its order can commit."""
        try:
            from aq_next.daily_scope_task import DailyScopeTaskContext
            from aq_next.paper_application import PaperApplication
            from aq_next.paper_runtime_resources import PaperRuntimeResources
            from aq_next.paper_scheduler import (
                PaperScheduler, ScheduledPaperResearch,
            )

            validator = getattr(self, "_daily_scope_task_validator", None)
            application = getattr(validator, "__self__", None)
            scheduler = self._emergency_control_owner
            spec = self._daily_research_spec
            task = getattr(holder, "daily_scope_task", None)
            if (
                type(holder) is not _DailyResearchScopeHolder
                or type(application) is not PaperApplication
                or getattr(validator, "__func__", None)
                    is not PaperApplication._resolve_daily_scope_task_context
                or type(scheduler) is not PaperScheduler
                or application._runtime is not self
                or application._scheduler is not scheduler
                or scheduler._profile_lease is not self.profile_lease
                or application._profile_lease is not self.profile_lease
                or type(task) is not ScheduledPaperResearch
                or task.task_key != holder.task_id
                or spec is None
                or spec.account_configuration_digest
                    != holder.root_configuration_digest
                or application._spec.account_configuration_digest
                    != holder.root_configuration_digest
                or application._closed or application._closing
                or self._closed
            ):
                raise ValueError("daily task owner changed")
            context = validator(task)
            if (
                type(context) is not DailyScopeTaskContext
                or context != holder.selected_context
                or context.task_key != task.task_key
                or context.schedule.daily_scope_binding_json
                    != task.daily_scope_binding_json
                or context.scope.binding_json != task.daily_scope_binding_json
                or context.scope.policy is not holder.selected_context.scope.policy
                or context.schedule.calendar_id != holder.calendar_id
                or tuple(context.schedule.trading_days) != holder.trading_days
            ):
                raise ValueError("daily task selection changed")
            state = self._ledger.snapshot()
            registered = self._ledger.policies.get(holder.policy.policy_id)
            encoded_policy = canonical(holder.policy.manifest())
            days = self._ledger.calendars.get(holder.calendar_id)
            if (
                state.get("account_id") != spec.account_id
                or registered is not holder.policy
                or state.get("policy_bindings", {}).get(holder.policy.policy_id)
                    != encoded_policy
                or tuple(days or ()) != tuple(holder.trading_days)
                or state.get("calendar_bindings", {}).get(holder.calendar_id)
                    != list(holder.trading_days)
                or policy_id != holder.policy.policy_id
                or calendar_id != holder.calendar_id
                or target_date not in holder.trading_days
            ):
                raise ValueError("daily execution binding changed")

            owner = getattr(application, "_runtime_qualification_resources", None)
            capability = getattr(application, "_runtime_qualified_capability", None)
            qualified_owner = getattr(owner, "_runtime_qualification_owner", None)
            if (type(owner) is not PaperRuntimeResources or owner is not holder.qualification_owner
                    or qualified_owner is None or getattr(qualified_owner, "_revoked", True)
                    or getattr(qualified_owner, "_retired", True)
                    or getattr(qualified_owner, "_generation", None) != holder.qualification_generation):
                raise ValueError("original runtime qualification changed")
            personal_execution = holder.personal_execution_capability
            if personal_execution is not None:
                if self._current_personal_task_execution() is not personal_execution:
                    raise ValueError("original task execution capability changed")
                self._revalidate_personal_task_execution(personal_execution, task_id=task.task_key)
                if (personal_execution.policy_id != holder.policy.policy_id
                        or personal_execution.policy_digest != _fingerprint(holder.policy.manifest())):
                    raise ValueError("original task execution policy changed")
            elif (capability is None or capability is not holder.runtime_capability
                  or getattr(qualified_owner, "_published", None) is not capability):
                raise ValueError("original runtime qualification changed")

            activation = holder.activation_binding
            configuration_text = holder.configuration_canonical_json
            if activation is not None:
                if type(configuration_text) is not str:
                    raise ValueError("approved daily configuration missing")
                activation = _validate_preset_activation_binding(
                    activation, task_key=task.task_key,
                )
                scheduler.assert_preset_activation_current(activation)
                from aq_next.paper_account_config import _parse_body
                from aq_next.data.paper_daily_source_consumer import (
                    _bound_daily_valuation_policy,
                )
                from aq_next.paper_account_config import _preset_policy_risk_terms

                body = _parse_body((configuration_text + "\n").encode("utf-8"))
                if (
                    body.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
                    or body.get("digest") != activation.get("configuration_digest")
                    or body.get("account_id") != spec.account_id
                    or body.get("strategy_version") != self._strategy_version
                    or body.get("calendar_id") != spec.calendar_id
                    or tuple(body.get("symbols", ())) != spec.symbols
                    or tuple(body.get("schedule", {}).get("trading_days", ()))
                        != spec.calendar_days
                ):
                    raise ValueError("approved daily configuration changed")
                approved = _bound_daily_valuation_policy(
                    self._ledger, spec.policy,
                    self._ledger.policies.get(body["policy_id"]),
                )
                if canonical(approved.manifest()) != canonical(
                    body["daily_execution_bundle"]["policy_manifest"]
                ):
                    raise ValueError("approved daily risk policy changed")
                chosen = context.scope.policy
                if (_preset_policy_risk_terms(approved.manifest())
                        != _preset_policy_risk_terms(chosen.manifest())):
                    from aq_next.daily_scope_adoption import (
                        _rebuild_daily_scope_risk_policy,
                    )

                    chosen = _rebuild_daily_scope_risk_policy(
                        context.scope, approved, root_policy=spec.policy,
                    )
                    registered = self._ledger.policies.get(chosen.policy_id)
                    if (registered is None or type(registered) is not type(chosen)
                            or canonical(registered.manifest()) != canonical(chosen.manifest())
                            or state.get("policy_bindings", {}).get(chosen.policy_id)
                                != canonical(chosen.manifest())):
                        raise ValueError("approved daily risk projection is unbound")
                    chosen = registered
            else:
                chosen = context.scope.policy
            if chosen is not holder.policy:
                raise ValueError("selected daily risk policy changed")

            if revalidate_sources and personal_execution is None:
                rows = owner.daily_scope_execution_dependencies(
                    application=application, profile_lease=self.profile_lease,
                    execution_policy=application._spec.policy,
                    daily_scope_task=task,
                )
                if not isinstance(rows, tuple) or not rows:
                    raise LedgerError(
                        "PAPER_DAILY_SCOPE_EXECUTION_QUALIFICATION_INVALID",
                        "daily task source/model qualification is missing",
                    )
                blockers = []
                for row in rows:
                    if getattr(row, "state", None) != "VERIFIED":
                        reason = getattr(row, "reason_code", None)
                        blockers.append(
                            reason if type(reason) is str and reason
                            else "PAPER_DAILY_SCOPE_EXECUTION_QUALIFICATION_INVALID"
                        )
                if blockers:
                    raise LedgerError(blockers[0], "daily task source/model qualification changed")
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and code.startswith(("PAPER_", "DAILY_", "PRESET_")):
                raise LedgerError(code, "daily task scope is no longer current") from exc
            raise LedgerError(
                "DAILY_RESEARCH_BINDING_INVALID",
                "daily task scope is no longer current",
            ) from exc

    def bind_daily_replay_market_time(self, *, knowledge_cutoff: str, decision_at: str, wall_valid_until: str) -> None:
        """Record D-034 market times without replacing the ledger clock."""
        from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT
        from aq_next.persistence.ledger import ClockReading, instant
        reading = self._ledger.clock()
        if type(reading) is not ClockReading:
            raise ApplicationRuntimeError("DAILY_REPLAY_MARKET_TIME_INVALID", "replay still requires the original clock")
        try:
            cutoff = instant(knowledge_cutoff)
            decision = instant(decision_at)
            wall_deadline = instant(wall_valid_until)
        except (TypeError, ValueError, LedgerError) as exc:
            raise ApplicationRuntimeError("DAILY_REPLAY_MARKET_TIME_INVALID", "replay market time is not a real instant") from exc
        if cutoff > decision or decision > reading.lower or wall_deadline <= reading.upper:
            raise ApplicationRuntimeError(
                "DAILY_REPLAY_MARKET_TIME_INVALID",
                "market decision must precede the wall sample, and the wall deadline must remain open",
            )
        with self._daily_replay_time_lock:
            self._daily_replay_market_time = {
                "contract_id": DAILY_REPLAY_DUAL_TIME_CONTRACT,
                "knowledge_cutoff": knowledge_cutoff,
                "decision_at": decision_at,
                "wall_valid_until": wall_valid_until,
            }
            self._publish_replay_cancel_cursor(decision_at)

    def advance_daily_replay_confirmation_time(self, *, confirmation_at: str) -> None:
        """Advance only D-035 confirmation; retain decision and the real clock."""
        from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT
        from aq_next.persistence.ledger import ClockReading, instant

        with self._daily_replay_time_lock:
            binding = getattr(self, "_daily_replay_market_time", None)
            reading = self._ledger.clock()
            try:
                if (type(binding) is not dict
                        or binding.get("contract_id") != DAILY_REPLAY_DUAL_TIME_CONTRACT
                        or type(reading) is not ClockReading
                        or reading.lower > reading.upper):
                    raise ValueError("a current replay binding and wall reading are required")
                cursor = instant(confirmation_at)
                prior = instant(binding.get("confirmation_at", binding["decision_at"]))
                if (cursor < prior or cursor > reading.lower
                        or instant(binding["wall_valid_until"]) <= reading.upper):
                    raise ValueError("confirmation regressed, is future, or binding expired")
            except (KeyError, TypeError, ValueError, LedgerError) as exc:
                raise ApplicationRuntimeError(
                    "DAILY_REPLAY_CONFIRMATION_TIME_INVALID", "confirmation requires a current monotone market cursor",
                ) from exc
            self._daily_replay_market_time = {**binding, "confirmation_at": cursor.isoformat()}
            self._publish_replay_cancel_cursor(cursor.isoformat())

    def clear_daily_replay_market_time(self) -> None:
        with self._daily_replay_time_lock:
            self._daily_replay_market_time = None
            self._publish_replay_cancel_cursor(None)

    def _publish_replay_cancel_cursor(self, cursor) -> None:
        coordinator = getattr(self, "_coordinator", None)
        inner = getattr(coordinator, "_coordinator", coordinator)
        if inner is not None:
            inner._daily_replay_market_cursor = cursor

    def _bound_replay_cancel_cursor(self, order_id: str):
        from aq_next.execution.daily_replay_time import cancel_market_cursor
        order = self._ledger.snapshot().get("orders", {}).get(order_id)
        terms = order.get("terms") if type(order) is dict else None
        contract = terms.get("replay_clock_contract_id") if type(terms) is dict else None
        binding = getattr(self, "_daily_replay_market_time", None)
        bound = binding.get("confirmation_at", binding.get("decision_at")) if type(binding) is dict else None
        return cancel_market_cursor(contract, bound=bound)

    def _daily_research_context(self, snapshot, now, *, reading=None):
        spec = self._daily_research_spec
        if spec is None:
            return None
        self._bind_daily_research_spec(spec)
        from aq_next.execution.daily_open_policy import daily_target_trading_day
        from aq_next.persistence.ledger import ClockReading
        reading = self._ledger.clock() if reading is None else reading
        if type(reading) is not ClockReading or now > reading.lower:
            raise ApplicationRuntimeError(
                "DAILY_DECISION_CLOCK_PENDING", "daily research clock interval has not completed",
            )
        scoped = getattr(self._daily_research_execution, "value", None)
        if scoped is None:
            policy = spec.policy
            trading_days = spec.calendar_days
        elif (
            type(scoped) is not _DailyResearchScopeHolder
            or scoped.root_configuration_digest != spec.account_configuration_digest
            or type(scoped.task_id) is not str or not scoped.task_id
            or type(scoped.calendar_id) is not str or not scoped.calendar_id
            or type(scoped.trading_days) is not tuple or not scoped.trading_days
        ):
            raise ApplicationRuntimeError(
                "DAILY_RESEARCH_BINDING_INVALID", "daily research scope holder is invalid",
            )
        else:
            policy = scoped.policy
            trading_days = scoped.trading_days
        binding = getattr(self, "_daily_replay_market_time", None)
        if binding is not None:
            if snapshot.knowledge_cutoff.isoformat() != binding["knowledge_cutoff"]:
                raise ApplicationRuntimeError(
                    "DAILY_REPLAY_MARKET_TIME_MISMATCH",
                    "historical replay cutoff must match the bound snapshot",
                )
            cutoff = binding["knowledge_cutoff"]
            decision = binding["decision_at"]
        else:
            cutoff = snapshot.knowledge_cutoff.isoformat()
            decision = now.isoformat()
        try:
            target = daily_target_trading_day(
                trading_days=trading_days, knowledge_cutoff=cutoff, decision_at=decision,
            )
        except LedgerError as exc:
            raise ApplicationRuntimeError(str(exc), "daily execution target is unavailable") from exc
        return {
            "policy": policy, "trading_days": trading_days,
            "knowledge_cutoff": cutoff, "decision_at": decision,
            "target_date": target, "reading": reading,
            "replay_clock_contract_id": None if binding is None else binding["contract_id"],
            "wall_valid_until": None if binding is None else binding["wall_valid_until"],
        }

    def _validate_research_execution_target(self, result, *, target_date, policy_id, calendar_id):
        policy = self._ledger.policies.get(policy_id)
        from aq_next.persistence.ledger import daily_open_capability
        if policy is not None and daily_open_capability(policy.manifest()) is not None:
            from aq_next.execution.daily_open_policy import daily_target_trading_day
            try:
                causality = _research_causality_kwargs(result, self._result_snapshot_bindings[result.result_id])
                replay_binding = getattr(self, "_daily_replay_market_time", None)
                if replay_binding is not None:
                    causality = {
                        "knowledge_cutoff": replay_binding["knowledge_cutoff"],
                        "decision_at": replay_binding["decision_at"],
                    }
                expected_target = daily_target_trading_day(
                    trading_days=tuple(self._ledger.calendars[calendar_id]), **causality,
                )
                if target_date != expected_target:
                    raise ValueError("daily target differs from the original calendar")
            except (KeyError, TypeError, ValueError, LedgerError) as exc:
                raise ApplicationRuntimeError(
                    "TARGET_BINDING_MISMATCH", "daily target must match the calendar-bound future opening",
                ) from exc
        elif _instant(result.task.expires_at, "expires_at").date().isoformat() != target_date:
            raise ApplicationRuntimeError("TARGET_BINDING_MISMATCH", "target_date must match the research expiry date")

    def _position_evidence(
        self, snapshot: Snapshot, instrument_ids: tuple[str, ...], *, now: datetime,
        reading: ClockReading | None = None,
    ) -> tuple[list[dict], tuple[str, ...]]:
        """Expose only position state needed to choose BUY versus EXIT.

        This is deliberately not an account API: the model receives no cash,
        quantity, order identifiers, risk limits or mutation handle.
        """
        from aq_next.persistence.ledger import canonical_instrument_identity

        state = self._ledger.snapshot()
        target_date = now.astimezone(SHANGHAI).date().isoformat()
        daily_context = (
            self._daily_research_context(snapshot, now, reading=reading)
            if getattr(self, "_daily_research_spec", None) is not None else None
        )
        if daily_context is not None:
            target_date = daily_context["target_date"]
        if self._decision_schema_version == 2:
            return self._weighted_position_evidence(
                snapshot, instrument_ids, now=now, state=state, target_date=target_date,
                daily_context=daily_context,
            )
        entries: list[dict] = []
        refs: list[str] = []
        for instrument_id in instrument_ids:
            held = any(
                canonical_instrument_identity(lot.get("instrument_id")) == instrument_id
                and lot.get("quantity", 0) > 0
                for lot in state.get("lots", ())
            )
            sellable = any(
                canonical_instrument_identity(lot.get("instrument_id")) == instrument_id
                and lot.get("quantity", 0) > 0
                and isinstance(lot.get("sellable_date"), str)
                and lot["sellable_date"] <= target_date
                for lot in state.get("lots", ())
            )
            ref = f"position:{snapshot.content_hash}:{instrument_id}"
            refs.append(ref)
            entries.append({
                "evidence_ref": ref,
                "kind": "POSITION_STATE",
                "instrument_id": instrument_id,
                "value": {
                    "position": "HELD" if held else "FLAT",
                    "sellable": bool(sellable),
                },
            })
        return entries, tuple(refs)

    def _weighted_position_evidence(
        self, snapshot: Snapshot, instrument_ids: tuple[str, ...], *,
        now: datetime, state: dict, target_date: str, daily_context=None,
    ) -> tuple[list[dict], tuple[str, ...]]:
        """Bind v2 research context to one complete, live held-position mark set."""
        from aq_next.persistence.ledger import canonical_instrument_identity

        resolver = self._valuation_resolver
        if not callable(resolver) and self._phase_valuation_binding is None and daily_context is None:
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_RESOLVER_UNAVAILABLE",
                "target-weight research requires fresh whole-account valuation marks",
            )
        held: dict[str, int] = {}
        sellable: dict[str, int] = {}
        try:
            for lot in state.get("lots", ()):
                symbol = lot["instrument_id"]
                quantity = lot["quantity"]
                if type(symbol) is not str or type(quantity) is not int or quantity < 0:
                    raise ValueError("ledger position schema")
                symbol = canonical_instrument_identity(symbol)
                held[symbol] = held.get(symbol, 0) + quantity
                if quantity and lot.get("sellable_date") <= target_date:
                    sellable[symbol] = sellable.get(symbol, 0) + quantity
            pending: dict[str, set[str]] = {}
            for order in state.get("orders", {}).values():
                if order.get("state") in TERMINAL:
                    continue
                terms = order.get("terms", {})
                symbol, side = terms.get("instrument_id"), terms.get("side")
                if type(symbol) is not str or side not in {"BUY", "SELL"}:
                    raise ValueError("ledger pending order schema")
                symbol = canonical_instrument_identity(symbol)
                pending.setdefault(symbol, set()).add(side)
        except (KeyError, TypeError, ValueError) as exc:
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_LEDGER_STATE_INVALID", "ledger position state cannot be valued"
            ) from exc
        requested = tuple(sorted(
            {symbol for symbol, quantity in held.items() if quantity > 0}
            | set(instrument_ids)
        ))
        phase_context = (
            None if daily_context is not None
            else self._phase_valuation_request_context(state, requested, target_date)
        )
        phase_reference = bool(
            isinstance(phase_context, dict)
            and phase_context.get("phase_id") in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}
        )
        close_reference = bool(
            isinstance(phase_context, dict)
            and phase_context.get("phase_id") == "CLOSE_AUCTION"
        )
        try:
            # A provider callback must not leak altered Decimal settings into
            # ledger validation or the research evidence arithmetic below.
            with localcontext(Context(prec=50)):
                if daily_context is not None:
                    from aq_next.data.paper_daily_decision_valuation import build_daily_decision_marks
                    marks = build_daily_decision_marks(
                        snapshot, account_id=state["account_id"], ledger_version=state["version"],
                        instrument_ids=requested, target_date=target_date,
                        trading_days=daily_context["trading_days"],
                        knowledge_cutoff=daily_context["knowledge_cutoff"],
                        decision_at=daily_context["decision_at"], policy=daily_context["policy"],
                        reading=daily_context["reading"],
                        replay_clock_contract_id=daily_context.get("replay_clock_contract_id"),
                    )
                elif phase_reference:
                    phase_context = self._issue_phase_valuation(
                        phase_context, state, requested, target_date, snapshot,
                    )
                    marks = phase_context["value"]
                elif close_reference:
                    phase_context = self._issue_close_auction_valuation(
                        phase_context, state, requested, target_date, snapshot,
                    )
                    marks = phase_context["value"]
                else:
                    if not callable(resolver):
                        raise ApplicationRuntimeError(
                            "PAPER_VALUATION_RESOLVER_UNAVAILABLE",
                            "continuous research needs the original fresh-mark resolver",
                        )
                    marks = resolver(requested, target_date)
        except Exception as exc:
            if isinstance(exc, ApplicationRuntimeError):
                raise
            code = getattr(exc, "code", None)
            if code == "PAPER_VALUATION_DEADLINE_UNSUPPORTED":
                from aq_next.data.paper_market_data import PaperMarketDataError

                if type(exc) is PaperMarketDataError:
                    missing = self._missing_daily_replay_position_valuation(
                        snapshot, instrument_ids, state=state, held=held,
                        sellable=sellable, pending=pending, source_error=code,
                    )
                    if missing is not None:
                        return missing
            if type(code) is not str or not code:
                code = "PAPER_VALUATION_MARKS_UNAVAILABLE"
            raise ApplicationRuntimeError(code, "fresh RAW valuation marks are unavailable") from exc
        if not isinstance(marks, Mapping) or type(marks.get("marks")) is not list:
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_MARK_SET_INVALID", "valuation resolver returned no exact mark set"
            )
        expected_account = state.get("account_id")
        expected_version = state.get("version")
        if (
            marks.get("schema") != (
                "AQN-PAPER-PHASE-VALUATION/1" if phase_reference else
                "AQN-PAPER-CLOSE-AUCTION-VALUATION/1" if close_reference else
                "AQN-PAPER-VALUATION-MARKS/1"
            )
            or marks.get("account_id") != expected_account
            or marks.get("ledger_version") != expected_version
            or marks.get("target_date") != target_date
            or marks.get("instrument_ids") != list(requested)
        ):
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_MARK_SET_INVALID", "valuation marks are not bound to this ledger state"
            )
        if not phase_reference:
            digest = marks.get("digest")
            unsigned = {key: value for key, value in marks.items() if key != "digest"}
            expected_digest = hashlib.sha256(canonical(unsigned).encode("utf-8")).hexdigest()
            if type(digest) is not str or digest != expected_digest:
                raise ApplicationRuntimeError(
                    "PAPER_VALUATION_MARK_SET_INVALID", "valuation marks failed integrity verification"
                )
        by_symbol: dict[str, Mapping] = {}
        for mark in marks["marks"]:
            if not isinstance(mark, Mapping):
                raise ApplicationRuntimeError("PAPER_VALUATION_MARK_SET_INVALID", "invalid valuation row")
            symbol = mark.get("instrument_id")
            if type(symbol) is not str or symbol in by_symbol:
                raise ApplicationRuntimeError("PAPER_VALUATION_MARK_SET_INVALID", "duplicate valuation row")
            try:
                price = Decimal(mark["price"])
            except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
                raise ApplicationRuntimeError("PAPER_VALUATION_MARK_SET_INVALID", "invalid mark price") from exc
            if (
                not price.is_finite() or price <= 0 or price > Decimal("10000000")
                or mark.get("price_basis") != "RAW"
                or mark.get("provider_id") != marks.get("provider_id")
                or type(mark.get("raw_row_digest")) is not str
                or len(mark["raw_row_digest"]) != 64
            ):
                raise ApplicationRuntimeError("PAPER_VALUATION_MARK_SET_INVALID", "invalid RAW mark proof")
            if phase_reference:
                if (
                    mark.get("price_kind") != (
                        "PREVIOUS_CLOSE" if phase_context["phase_id"] == "OPEN_AUCTION"
                        else "OFFICIAL_CLOSE"
                    )
                    or type(mark.get("reference_date")) is not str
                    or mark.get("status") != "TRADABLE"
                    or mark.get("corporate_actions_status") != "NO_UNAPPLIED_ACTIONS"
                ):
                    raise ApplicationRuntimeError(
                        "PHASE_VALUATION_EVIDENCE_INCOMPLETE", "reference mark semantics are invalid",
                    )
            if close_reference and (
                mark.get("price_kind") != "CLOSE_AUCTION_INDICATIVE_REFERENCE"
                or mark.get("source_phase") != "CLOSE_AUCTION"
                or mark.get("finality_state") != "PRE_FINAL"
                or mark.get("price_basis") != "RAW"
                or marks.get("evidence_class") not in {"SOURCE_QUALIFIED", "CONTROLLED"}
            ):
                raise ApplicationRuntimeError(
                    "CLOSE_AUCTION_VALUATION_EVIDENCE_INCOMPLETE",
                    "CLOSE marks must remain RAW pre-final valuation-only references",
                )
            by_symbol[symbol] = {**mark, "price": price}
        if set(by_symbol) != set(requested):
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_MARK_SET_INVALID", "valuation mark coverage is incomplete"
            )
        try:
            cash = Decimal(state["cash"])
            with localcontext(Context(prec=50)):
                equity = cash + sum(
                    Decimal(held.get(symbol, 0)) * Decimal(by_symbol[symbol]["price"])
                    for symbol in requested
                )
                if not equity.is_finite() or equity <= 0:
                    raise ValueError("net equity")
                entries: list[dict] = []
                refs: list[str] = []
                for symbol in instrument_ids:
                    quantity = held.get(symbol, 0)
                    weight_bps = int((Decimal(quantity) * Decimal(by_symbol[symbol]["price"])
                                      * Decimal(10000) / equity).to_integral_value(rounding=ROUND_FLOOR))
                    directions = sorted(pending.get(symbol, set()))
                    ref = f"position:{snapshot.content_hash}:{symbol}"
                    refs.append(ref)
                    entries.append({
                        "evidence_ref": ref,
                        "kind": "POSITION_STATE",
                        "instrument_id": symbol,
                        "value": {
                            "position": "HELD" if quantity else "FLAT",
                            "current_weight_bps": weight_bps,
                            "sellable": bool(sellable.get(symbol, 0)),
                            "pending_direction": directions[0] if len(directions) == 1 else (
                                "MIXED" if directions else None
                            ),
                            "mark_provider_id": by_symbol[symbol]["provider_id"],
                            "mark_event_time": by_symbol[symbol]["event_time"],
                            "mark_digest": by_symbol[symbol]["raw_row_digest"],
                            **({
                                "mark_price_kind": "PREVIOUS_COMPLETE_DAILY_CLOSE",
                                "mark_reference_date": marks["market_input_day"],
                                "mark_received_at": by_symbol[symbol]["received_at"],
                                "mark_valuation_purpose": marks["valuation_purpose"],
                            } if daily_context is not None else {}),
                                **({
                                "mark_price_kind": by_symbol[symbol]["price_kind"],
                                "mark_reference_date": by_symbol[symbol]["reference_date"],
                                "mark_verified_at": marks["verified_at"],
                                "mark_valid_until": marks["valid_until"],
                                "mark_status": by_symbol[symbol]["status"],
                                "mark_corporate_actions_status": by_symbol[symbol]["corporate_actions_status"],
                                "mark_evidence_class": marks["evidence_class"],
                                } if phase_reference else {}),
                                **({
                                    "mark_price_kind": by_symbol[symbol]["price_kind"],
                                    "mark_source_phase": by_symbol[symbol]["source_phase"],
                                    "mark_finality_state": by_symbol[symbol]["finality_state"],
                                    "mark_source_as_of": by_symbol[symbol]["source_as_of"],
                                    "mark_publisher_available_at": by_symbol[symbol]["publisher_available_at"],
                                    "mark_acquired_at": by_symbol[symbol]["acquired_at"],
                                    "mark_verified_at": marks["verified_at"],
                                    "mark_valid_until": marks["valid_until"],
                                    "mark_status": by_symbol[symbol]["status"],
                                    "mark_corporate_actions_status": by_symbol[symbol]["corporate_actions_status"],
                                    "mark_evidence_class": marks["evidence_class"],
                                    "mark_use": "VALUATION_ONLY",
                                } if close_reference else {}),
                        },
                    })
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise ApplicationRuntimeError(
                "PAPER_VALUATION_EQUITY_INVALID", "net equity evidence could not be computed"
            ) from exc
        if phase_reference or close_reference:
            self._phase_valuation_run.context = phase_context
        return entries, tuple(refs)

    def _missing_daily_replay_position_valuation(
        self, snapshot, instrument_ids, *, state, held, sellable, pending, source_error,
    ):
        """Keep actual position facts when an issued daily replay has no minute marks.

        This returns missing evidence, never valuation or an execution capability.
        All ordinary, phase, recovery and invalid-source paths retain their error.
        """
        from aq_next.backtest_replay import ReplayBacktestClock
        from aq_next.backtest_runner import replay_team_source_contract_ids
        from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.paper_application import _AutomaticPermitGate
        from aq_next.research.team_factory import PaperTeamRunnerFactory

        resolver = self._valuation_resolver
        market = getattr(resolver, "__self__", None)
        clock = self._ledger.clock
        factory = self._team_runner_factory
        lease = self.profile_lease
        gate = getattr(self, "_automatic_permit_gate", None)
        if (self._mode != "PAPER" or self._decision_schema_version != 2
                or self._phase_valuation_binding is not None
                or type(clock) is not ReplayBacktestClock
                or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.valuation_marks
                or getattr(market, "_runtime", None) is not self
                or getattr(market, "_clock", None) is not clock
                or type(factory) is not PaperTeamRunnerFactory or factory._clock is not clock
                or factory.record_store is not self._team_record_store
                or factory.record_store._profile_lease is not lease
                or Path(factory._profile_dir).resolve(strict=True) != self._profile_dir
                or type(factory.disclosure_registry) is not EquityDisclosureProviderRegistry
                or factory.disclosure_registry._profile_lease is not lease
                or factory.disclosure_registry._contracts
                or type(gate) is not _AutomaticPermitGate
                or gate.current_team_recovery_permit() is not None):
            return None
        configuration = json.loads(factory._configuration_json)
        if (configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/4"
                or configuration.get("account_id") != state.get("account_id")
                or configuration.get("minute_bar_source_provider_contract_ids") != []):
            return None
        permit = gate.current_permit()
        gate.assert_permit(permit)
        lease.assert_owner()
        if replay_team_source_contract_ids(
            market, profile_dir=self._profile_dir, profile_lease=lease,
        ) != ():
            return None
        gate.assert_permit(permit)
        entries, refs = [], []
        for symbol in instrument_ids:
            directions = sorted(pending.get(symbol, set()))
            ref = f"position:{snapshot.content_hash}:{symbol}"
            refs.append(ref)
            entries.append({
                "evidence_ref": ref, "kind": "POSITION_STATE", "instrument_id": symbol,
                "value": {
                    "position": "HELD" if held.get(symbol, 0) else "FLAT",
                    "sellable": bool(sellable.get(symbol, 0)),
                    "pending_direction": directions[0] if len(directions) == 1 else (
                        "MIXED" if directions else None
                    ),
                    "valuation_status": "UNAVAILABLE", "current_weight_bps": None,
                    "valuation_reason_code": "NO_MINUTE_SOURCE", "valuation_source_error": source_error,
                    "valuation_scope": "WHOLE_ACCOUNT_HELD_AND_TARGETS",
                    "mark_provider_id": None, "mark_event_time": None, "mark_digest": None,
                },
            })
        return entries, tuple(refs)

    @staticmethod
    def _decode_research_result(payload: dict) -> RuntimeResearchResult:
        try:
            old_fields = {
                "result_id", "mode", "task", "intents", "provenance",
                "acceptable_for_paper", "ledger_version",
            }
            allowed_payloads = {
                frozenset(old_fields),
                frozenset(old_fields | {"research_completed_at"}),
                frozenset(old_fields | {"team_run_id", "team_binding_hash"}),
                frozenset(old_fields | {"research_completed_at", "team_run_id", "team_binding_hash"}),
            }
            allowed_payloads |= {
                frozenset(set(fields) | {"preset_activation_binding"})
                for fields in tuple(allowed_payloads)
            }
            allowed_payloads |= {
                frozenset(set(fields) | {"scope_limitations"})
                for fields in tuple(allowed_payloads)
            }
            if type(payload) is not dict or frozenset(payload) not in allowed_payloads:
                raise ValueError("result schema")
            task_payload = dict(payload["task"])
            task_v1_fields = {
                "task_id", "snapshot_id", "strategy_version", "instrument_ids",
                "evidence_refs", "created_at", "expires_at", "data_origin",
            }
            if set(task_payload) == task_v1_fields:
                decision_version = 1
            elif set(task_payload) == task_v1_fields | {"decision_schema_version"}:
                if type(task_payload.get("decision_schema_version")) is not int or task_payload[
                    "decision_schema_version"
                ] != 2:
                    raise ValueError("task decision schema version")
                decision_version = 2
            else:
                raise ValueError("task schema")
            task_payload["instrument_ids"] = tuple(task_payload["instrument_ids"])
            task_payload["evidence_refs"] = tuple(task_payload["evidence_refs"])
            task = ResearchTask(**task_payload)
            intents = []
            intent_v1_fields = {
                "task_id", "snapshot_id", "strategy_version", "instrument_id", "action",
                "rationale", "evidence_refs", "counter_evidence", "invalidation_conditions",
                "expires_at", "response_hash", "model_origin", "data_origin",
            }
            seen_instruments: set[str] = set()
            for item in payload["intents"]:
                item = dict(item)
                if decision_version == 1:
                    if set(item) != intent_v1_fields:
                        raise ValueError("v1 intent schema")
                else:
                    if set(item) != intent_v1_fields | {
                        "decision_schema_version", "target_weight_bps",
                    } or type(item.get("decision_schema_version")) is not int or item[
                        "decision_schema_version"
                    ] != 2:
                        raise ValueError("v2 intent schema")
                    weight = item["target_weight_bps"]
                    if type(weight) is not int or not 0 <= weight <= 10_000:
                        raise ValueError("v2 target weight")
                    if item.get("action") in {"BUY", "ADD"} and weight == 0:
                        raise ValueError("v2 buy/add target weight")
                    if item.get("action") == "EXIT" and weight != 0:
                        raise ValueError("v2 exit target weight")
                if any(
                    item.get(name) != getattr(task, name)
                    for name in ("task_id", "snapshot_id", "strategy_version", "expires_at", "data_origin")
                ):
                    raise ValueError("intent task binding")
                instrument_id = item.get("instrument_id")
                if instrument_id not in task.instrument_ids or instrument_id in seen_instruments:
                    raise ValueError("intent instrument scope")
                seen_instruments.add(instrument_id)
                for field in ("evidence_refs", "counter_evidence", "invalidation_conditions"):
                    item[field] = tuple(item[field])
                intents.append(ResearchIntent(**item))
            if seen_instruments != set(task.instrument_ids) or any(
                intent.decision_schema_version != decision_version for intent in intents
            ):
                raise ValueError("intent contract mismatch")
            team_run_id = payload.get("team_run_id")
            team_binding_hash = payload.get("team_binding_hash")
            has_team_reference_fields = (
                "team_run_id" in payload or "team_binding_hash" in payload
            )
            if (team_run_id is None) != (team_binding_hash is None):
                raise ValueError("unpaired team reference")
            if has_team_reference_fields and team_run_id is None:
                raise ValueError("empty team reference")
            if team_run_id is not None:
                from aq_next.research.team_runtime import expected_team_run_id
                if (decision_version != 2 or not isinstance(team_run_id, str) or not team_run_id
                        or not isinstance(team_binding_hash, str)
                        or re.fullmatch(r"[0-9a-f]{64}", team_binding_hash) is None
                        or expected_team_run_id(task) != team_run_id):
                    raise ValueError("team result reference")
            provenance_payload = dict(payload["provenance"])
            provenance_payload["evidence_refs"] = tuple(provenance_payload["evidence_refs"])
            completed_at = payload.get("research_completed_at")
            if completed_at is not None:
                completed = _instant(completed_at, "research_completed_at")
                if not _instant(task.created_at, "created_at") <= completed < _instant(
                    task.expires_at, "expires_at"
                ):
                    raise ValueError("research completion time")
            activation_binding = payload.get("preset_activation_binding")
            if activation_binding is not None:
                activation_binding = _validate_preset_activation_binding(
                    activation_binding, task_key=task.task_id,
                )
            scope_limitations = payload.get("scope_limitations", [])
            if (type(scope_limitations) is not list or len(scope_limitations) > 30000
                    or any(type(row) is not dict or set(row) != {"instrument_id", "kind"}
                           or type(row["instrument_id"]) is not str or not row["instrument_id"]
                           or row["instrument_id"] in task.instrument_ids
                           or row["kind"] not in {"MARKET", "FINANCIAL", "NEWS_ANNOUNCEMENT"}
                           for row in scope_limitations)
                    or len({(row["instrument_id"], row["kind"]) for row in scope_limitations})
                    != len(scope_limitations)):
                raise ValueError("research scope limitations")
            return RuntimeResearchResult(
                payload["result_id"], payload["mode"], task, tuple(intents),
                ResearchProvenance(**provenance_payload), payload["acceptable_for_paper"],
                payload["ledger_version"], completed_at, team_run_id, team_binding_hash,
                activation_binding,
                tuple(dict(row) for row in scope_limitations),
            )
        except (KeyError, TypeError, ValueError, ApplicationRuntimeError) as exc:
            raise ApplicationRuntimeError(
                "PAPER_SESSION_RECOVERY_FAILED", "persisted research handle has an invalid schema"
            ) from exc

    def _decode_persisted_research(self, meta, body, binding, binding_hash):
        """Verify one original research handle without restoring or issuing it."""
        result = self._decode_research_result(body.get("result"))
        fingerprint = _research_result_fingerprint(result)
        has_binding_team = "team_run_id" in binding or "team_binding_hash" in binding
        if (
            _fingerprint(binding) != binding_hash
            or result.result_id != _fingerprint(_research_result_unsigned(result))
            or body.get("result_fingerprint") != fingerprint
            or binding.get("result_fingerprint") != fingerprint
            or binding.get("result_id") != result.result_id
            or binding.get("session_id") != meta["session_id"]
            or binding.get("profile_binding") != meta["profile_binding"]
            or binding.get("account_id") != meta["account_id"]
            or binding.get("mode") != "PAPER" or result.mode != "PAPER"
            or binding.get("strategy_version") != self._strategy_version
            or result.task.strategy_version != self._strategy_version
            or binding.get("snapshot_ref") != result.provenance.snapshot_ref
            or binding.get("snapshot_content_hash") != result.provenance.snapshot_content_hash
            or binding.get("snapshot_origin") != result.provenance.data_origin
            or binding.get("ledger_version") != result.ledger_version
            or binding.get("preset_activation_binding") != result.preset_activation_binding
            or has_binding_team != (result.team_run_id is not None)
            or (result.team_run_id is not None and (
                binding.get("team_run_id") != result.team_run_id
                or binding.get("team_binding_hash") != result.team_binding_hash
            ))
            or type(result.ledger_version) is not int
            or type(binding.get("snapshot_cutoff")) is not str
        ):
            raise ApplicationRuntimeError(
                "PAPER_SESSION_RECOVERY_FAILED", "persisted research binding is inconsistent"
            )
        self._verify_snapshot_binding(binding)
        if result.team_run_id is not None:
            if self._team_record_store is None:
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_RECOVERY_FAILED", "@2 team journal store is unavailable"
                )
            from aq_next.research.team_runtime import (
                PaperTeamRuntimeError,
                trusted_runtime_identity,
                verify_completed_team_run,
            )
            try:
                verify_completed_team_run(
                    self._team_record_store,
                    task=result.task,
                    result_id=result.result_id,
                    team_run_id=result.team_run_id,
                    binding_hash=result.team_binding_hash,
                    snapshot_hash=result.provenance.snapshot_content_hash,
                    runtime_identity=trusted_runtime_identity(meta),
                    intents=result.intents,
                    preset_activation_binding=result.preset_activation_binding,
                )
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_RECOVERY_FAILED", "persisted team journal does not match research result"
                ) from exc
        return result, fingerprint

    def _verified_round_source(self, proof):
        from aq_next.execution.round_attribution import verify_round_source_proof
        from aq_next.paper_scheduler import PaperScheduler
        # Constructor-only reader: STARTING, unregistered, no open/sealing,
        # worker, task claim or executable scheduler capability.
        reader = PaperScheduler(self._profile_dir, profile_lease=self._session_store._profile_lease,
                                runner=lambda _task: None)
        verify_round_source_proof(self, reader, proof)

    def _finish_round_attribution(self, repair):
        current = self._ledger.snapshot()
        proof = self._coordinator.reconcile_round_attribution(repair["command_key"])
        if (proof["proof"] != repair["proof"] or proof["receipt"] != repair["receipt"]
                or proof["expected_version"] != repair["expected_version"]
                or current["version"] != repair["expected_version"] + 1
                or _anchor_digest(current) != proof["ledger_state_hash"]
                or current["hard_lock"] or current.get("timing_pending")):
            raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED", "maintenance commit lacks its exact current anchor")
        self._verified_round_source(repair["proof"])
        self._session_store.record_round_attribution(**repair, ledger_state=current)
        self._anchored_ledger_version, self._anchored_ledger_state_hash = current["version"], _anchor_digest(current)
        self._session_store.clear_provisional_ledger_anchor()

    @_paper_operation
    def record_round_attribution(self, *, scheduler, order_id, proof_digest, expected_ledger_version, command_key,
                                 legacy_quota_path=None):
        from aq_next.execution.round_attribution import (
            diagnose_round_attribution, validate_attribution_handle, RoundAttributionError,
        )
        if (self._session_store is None or type(expected_ledger_version) is not int or expected_ledger_version < 0
                or type(order_id) is not str or not 1 <= len(order_id) <= 256
                or type(command_key) is not str or not 1 <= len(command_key) <= 256
                or any(ord(c) < 32 for c in command_key) or type(proof_digest) is not str
                or len(proof_digest) != 64 or any(c not in "0123456789abcdef" for c in proof_digest)):
            raise RoundAttributionError("ROUND_ATTRIBUTION_REQUEST_INVALID")
        prepared_key, final_key = "round-attribution-prepared:" + command_key, "round-attribution:" + command_key
        with self._session_store.coordinator_commit_guard():
            if self._pending_lifecycle_recovery_repairs or self._pending_recovery_repairs:
                raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_REPAIR_REQUIRED", "another exact session recovery is pending")
            pending = self._pending_attribution_recovery_repairs
            if pending and pending[0]["command_key"] != command_key:
                raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_REPAIR_REQUIRED", "exact maintenance recovery is pending")
            self._assert_runtime_active(repair_key=(prepared_key, final_key))
            meta, rows = self._session_store.load()
            prepared = next((row for row in rows if row[0] == prepared_key), None)
            final = next((row for row in rows if row[0] == final_key), None)
            if prepared is not None:
                binding = validate_attribution_handle(prepared, meta)
                if (binding["order_id"] != order_id or binding["proof_digest"] != proof_digest
                        or binding["expected_version"] != expected_ledger_version):
                    raise RoundAttributionError("ROUND_ATTRIBUTION_IDEMPOTENCY_CONFLICT")
                source = prepared[2]["proof"]
                if final is not None:
                    validate_attribution_handle(final, meta, prepared=prepared)
                    proof = self._coordinator.reconcile_round_attribution(command_key)
                    if proof["proof"] != source or proof["receipt"] != final[2]["receipt"]:
                        raise RoundAttributionError("ROUND_ATTRIBUTION_RECEIPT_INVALID")
                    pending[:] = [item for item in pending if item["command_key"] != command_key]
                    self._session_store.clear_provisional_ledger_anchor()
                    return proof["receipt"]
                receipt = self._ledger.command_receipt(command_key)
                if receipt["status"] == "COMMITTED":
                    repair = dict(command_key=command_key, proof=source, expected_version=expected_ledger_version,
                                  prepared_binding_hash=prepared[3], receipt=receipt["result"])
                    self._finish_round_attribution(repair)
                    pending[:] = [item for item in pending if item["command_key"] != command_key]
                    return repair["receipt"]
                if receipt["status"] != "ABSENT":
                    raise RoundAttributionError("ROUND_ATTRIBUTION_NOT_COMMITTED")
            report = diagnose_round_attribution(self, scheduler, legacy_quota_path=legacy_quota_path)
            if report["ledger_version"] != expected_ledger_version:
                raise RoundAttributionError("VERSION_CONFLICT")
            if report["migration_code"] is not None:
                raise RoundAttributionError(report["migration_code"])
            candidates = [row for row in report["rows"] if row["order_id"] == order_id and row["status"] == "ROUND_SOURCE_PROVEN"]
            if len(candidates) != 1 or candidates[0]["proof"]["proof_digest"] != proof_digest:
                raise RoundAttributionError("ROUND_ATTRIBUTION_SOURCE_REQUIRED")
            source = candidates[0]["proof"]
            current = self._ledger.snapshot()
            before = _anchor_digest(current)
            if prepared is None:
                self._session_store.record_round_attribution_prepared(command_key=command_key, proof=source,
                    expected_version=expected_ledger_version, before_state_hash=before)
                _meta, rows = self._session_store.load()
                prepared = next(row for row in rows if row[0] == prepared_key)
            else:
                if prepared[2]["proof"] != source or binding["before_state_hash"] != before:
                    raise RoundAttributionError("ROUND_ATTRIBUTION_IDEMPOTENCY_CONFLICT")
            try:
                receipt = self._coordinator.record_round_attribution(command_key, expected_ledger_version, source,
                                                                    before_state_hash=before)
                repair = dict(command_key=command_key, proof=source, expected_version=expected_ledger_version,
                              prepared_binding_hash=prepared[3], receipt=receipt)
                self._finish_round_attribution(repair)
                return receipt
            except BaseException:
                # Preserve a committed-but-incomplete maintenance gap as an
                # explicit gate, including a fault immediately after commit.
                committed = self._ledger.command_receipt(command_key)
                if committed["status"] == "COMMITTED":
                    repair = dict(command_key=command_key, proof=source, expected_version=expected_ledger_version,
                                  prepared_binding_hash=prepared[3], receipt=committed["result"])
                    pending[:] = [repair]
                    self._session_store.note_provisional_ledger_state(self._ledger.snapshot())
                raise

    def persistent_round_facts(self, *, handle_keys=None):
        """Internal verified read; never reconciles commands or repairs handles.

        Domain decoding is shared with recovery. Raw results remain in process;
        the diagnostic API publishes only bounded source references and hashes.
        """
        store = self._session_store
        if store is None:
            raise ApplicationRuntimeError("ROUND_SOURCE_UNAVAILABLE", "persistent session required")
        with store.operation_guard():
            raw = getattr(self._coordinator, "_coordinator", self._coordinator)
            meta = store.verify_context(ledger_state=self._ledger.snapshot(),
                strategy_version=self._strategy_version, jobs_path=raw.jobs_path)
            loaded_meta, rows = store.load()
            if handle_keys is not None:
                if (type(handle_keys) not in {list, tuple} or not 1 <= len(handle_keys) <= 8
                        or any(type(key) is not str or not 1 <= len(key) <= 256 for key in handle_keys)
                        or len(set(handle_keys)) != len(handle_keys)):
                    raise ApplicationRuntimeError("ROUND_SOURCE_UNAVAILABLE", "invalid source selection")
                rows = [row for row in rows if row[0] in handle_keys]
                if len(rows) != len(handle_keys):
                    raise ApplicationRuntimeError("ROUND_SOURCE_UNAVAILABLE", "source handle missing")
            if meta != loaded_meta or meta != self._session_metadata or len(rows) > 5000:
                raise ApplicationRuntimeError("ROUND_SOURCE_UNAVAILABLE", "session changed or exceeds bound")
            results = {}
            for key, kind, body, binding_hash, _seq in rows:
                binding = body.get("binding")
                if type(binding) is not dict or _fingerprint(binding) != binding_hash:
                    raise ApplicationRuntimeError("ROUND_SOURCE_UNAVAILABLE", "invalid session binding")
                if kind == "RESEARCH":
                    result, fingerprint = self._decode_persisted_research(meta, body, binding, binding_hash)
                    issued_binding = self._result_snapshot_bindings.get(result.result_id, {})
                    if (key != "research:" + result.result_id
                            or self._issued_results.get(result.result_id) != fingerprint
                            or any(issued_binding.get(name) != binding.get(name) for name in (
                                "snapshot_ref", "snapshot_content_hash", "snapshot_id",
                                "snapshot_revision_id", "snapshot_cutoff", "snapshot_origin"))):
                        raise ApplicationRuntimeError("ROUND_SOURCE_UNAVAILABLE", "research not bound to runtime")
                    results[result.result_id] = result
            return {"meta": meta, "rows": rows, "results": results,
                    "head_digest": _fingerprint([meta, rows])}

    def _restore_persistent_handles(self, *, repair_prepared: bool) -> None:
        try:
            meta, rows = self._session_store.load()
            expected_versions: dict[str, int] = {}
            research_bindings: dict[str, str] = {}
            acceptances = []
            prepared_acceptances = []
            controls = []
            confirmations = []
            expirations = []
            close_plans: list[tuple[dict, dict]] = []
            recorded_manual_keys: set[str] = set()
            recorded_manual_receipts: dict[str, dict] = {}
            recorded_expiration_keys: set[str] = set()
            recorded_lifecycle_keys: set[str] = set()
            mutations: list[tuple[int, int, str]] = []
            for _key, kind, body, binding_hash, _seq in rows:
                binding = body.get("binding") if type(body) is dict else None
                if type(binding) is not dict or _fingerprint(binding) != binding_hash:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "persisted handle binding does not match its digest"
                    )
                if kind == "RESEARCH":
                    result, fingerprint = self._decode_persisted_research(meta, body, binding, binding_hash)
                    self._issued_results[result.result_id] = fingerprint
                    self._recovered_results[result.result_id] = result
                    expected_versions[result.result_id] = result.ledger_version
                    research_bindings[result.result_id] = binding_hash
                    self._result_snapshot_bindings[result.result_id] = dict(binding)
                elif kind == "ACCEPTANCE":
                    acceptances.append((body, binding, _seq))
                elif kind == "ACCEPTANCE_PREPARED":
                    prepared_acceptances.append((body, binding, binding_hash, _seq))
                elif kind in {"ROUND_ATTRIBUTION_PREPARED", "ROUND_ATTRIBUTION"}:
                    pass  # Validated against original sources/receipts below.
                elif kind == "CONTROL":
                    controls.append((body, binding, _seq))
                elif kind == "CONFIRMATION":
                    confirmations.append((body, binding, _seq))
                elif kind == "EXPIRATION":
                    expirations.append((body, binding, _seq))
                elif kind == "CLOSE_AVAILABLE_PLAN":
                    plan = body.get("plan")
                    if (
                        set(body) != {"plan", "binding"}
                        or type(plan) is not dict
                        or plan.get("schema") != "AQN-CLOSE-AVAILABLE/1"
                        or plan.get("command_key") != binding.get("command_key")
                        or plan.get("account_id") != meta["account_id"]
                        or plan.get("initial_ledger_version")
                        != binding.get("initial_ledger_version")
                        or binding.get("session_id") != meta["session_id"]
                        or binding.get("profile_binding") != meta["profile_binding"]
                        or binding.get("account_id") != meta["account_id"]
                        or binding.get("mode") != "PAPER"
                        or binding.get("plan_hash") != _fingerprint(plan)
                        or type(binding.get("initial_ledger_version")) is not int
                        or not isinstance(binding.get("initial_ledger_state_hash"), str)
                    ):
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_RECOVERY_FAILED",
                            "persisted close-available plan binding is inconsistent",
                        )
                    close_plans.append((plan, binding))
                else:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "persisted handle kind is unsupported"
                    )
            for body, binding, binding_hash, _handle_seq in prepared_acceptances:
                result_id, instrument_id = binding.get("result_id"), binding.get("instrument_id")
                request = _fingerprint({
                    "result_id": result_id, "instrument_id": instrument_id,
                    "target_date": binding.get("target_date"), "policy_id": binding.get("policy_id"),
                    "calendar_id": binding.get("calendar_id"),
                })
                if (
                    body.keys() != {"binding"}
                    or result_id not in self._recovered_results
                    or binding.get("session_id") != meta["session_id"]
                    or binding.get("profile_binding") != meta["profile_binding"]
                    or binding.get("account_id") != meta["account_id"]
                    or binding.get("mode") != "PAPER"
                    or binding.get("research_binding_hash") != research_bindings.get(result_id)
                    or binding.get("acceptance_request") != request
                    or type(binding.get("expected_version")) is not int
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "persisted prepared acceptance is inconsistent"
                    )
                self._prepared_acceptances[(result_id, instrument_id)] = (
                    request, binding["expected_version"], binding_hash,
                )
            for body, binding, handle_seq in acceptances:
                result_id = binding.get("result_id")
                result = self._recovered_results.get(result_id)
                instrument_id = binding.get("instrument_id")
                request = _fingerprint({
                    "result_id": result_id, "instrument_id": instrument_id,
                    "target_date": binding.get("target_date"), "policy_id": binding.get("policy_id"),
                    "calendar_id": binding.get("calendar_id"),
                })
                expected = binding.get("expected_version")
                command_version = binding.get("command_version")
                receipt = body.get("receipt")
                intent = result.intent_for(instrument_id) if result is not None else None
                sizing = body.get("sizing") if type(body) is dict else None
                v2_acceptance = (
                    intent is not None and getattr(intent, "decision_schema_version", 1) == 2
                )
                v2_sizing = v2_acceptance and receipt.get("state") != "HOLD" if type(receipt) is dict else False
                if (
                    result is None
                    or binding.get("session_id") != meta["session_id"]
                    or binding.get("profile_binding") != meta["profile_binding"]
                    or binding.get("account_id") != meta["account_id"]
                    or binding.get("mode") != "PAPER"
                    or binding.get("research_binding_hash") != research_bindings.get(result_id)
                    or binding.get("prepared_binding_hash") != self._prepared_acceptances.get(
                        (result_id, instrument_id), (None, None, None)
                    )[2]
                    or binding.get("acceptance_request") != request
                    or expected != expected_versions.get(result_id)
                    or type(expected) is not int
                    or type(receipt) is not dict
                    or (v2_sizing and (
                        body.keys() != {"receipt", "sizing", "binding"}
                        or type(sizing) is not dict
                        or binding.get("sizing_hash") != _fingerprint(sizing)
                    ))
                    or (not v2_sizing and (
                        body.keys() != {"receipt", "binding"} or "sizing_hash" in binding
                    ))
                    or binding.get("receipt_hash") != _fingerprint(receipt)
                    or (command_version is not None and (
                        type(command_version) is not int
                        or command_version != expected + 1
                        or receipt.get("version") != command_version
                    ))
                    or (command_version is None and not (
                        receipt.get("state") == "HOLD"
                        or v2_sizing and receipt.get("state") == "NO_ORDER"
                        and set(receipt) == {"state", "reason", "orders_created"}
                        and type(receipt.get("orders_created")) is int
                        and receipt.get("orders_created") == 0
                        and type(receipt.get("reason")) is str
                    ))
                    or (binding.get("ledger_state_hash") is not None
                        and not isinstance(binding.get("ledger_state_hash"), str))
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "persisted acceptance binding is inconsistent"
                    )
                causality = _research_causality_kwargs(
                    result, self._result_snapshot_bindings[result_id]
                )
                try:
                    verified = self._coordinator.reconcile_intent(
                        intent, target_date=binding["target_date"], policy_id=binding["policy_id"],
                        calendar_id=binding["calendar_id"], expected_version=expected,
                        **causality,
                    )
                    verified_receipt, verified_sizing = _split_acceptance_receipt(verified, intent)
                except Exception as exc:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "coordinator acceptance could not be restored"
                    ) from exc
                if (
                    _fingerprint(verified_receipt) != _fingerprint(receipt)
                    or (v2_sizing and verified_sizing != sizing)
                    or (not v2_sizing and verified_sizing is not None)
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "acceptance receipt does not match coordinator state"
                    )
                self._accepted_intents[(result_id, instrument_id)] = (request, expected)
                if command_version is not None:
                    expected_versions[result_id] = command_version
                    if binding.get("ledger_state_hash") is not None:
                        mutations.append((handle_seq, command_version, binding["ledger_state_hash"]))
            self._result_expected_versions.update(expected_versions)
            for body, binding, handle_seq in controls:
                receipt = body.get("receipt")
                action = binding.get("action")
                if action == "BIND_EXECUTION_POLICY":
                    if (
                        binding.get("session_id") != meta["session_id"]
                        or binding.get("profile_binding") != meta["profile_binding"]
                        or binding.get("account_id") != meta["account_id"]
                        or binding.get("mode") != "PAPER"
                        or not isinstance(binding.get("control_key"), str)
                        or type(binding.get("ledger_version")) is not int
                        or type(receipt) is not dict
                        or receipt.get("status") != "BOUND"
                        or binding.get("receipt_hash") != _fingerprint(receipt)
                        or not isinstance(binding.get("ledger_state_hash"), str)
                    ):
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_RECOVERY_FAILED", "persisted bind binding is inconsistent"
                        )
                    mutations.append((handle_seq, binding["ledger_version"], binding["ledger_state_hash"]))
                    continue
                if action == "MANUAL_ORDER":
                    if (
                        binding.get("session_id") != meta["session_id"]
                        or binding.get("profile_binding") != meta["profile_binding"]
                        or binding.get("account_id") != meta["account_id"]
                        or binding.get("mode") != "PAPER"
                        or not isinstance(binding.get("control_key"), str)
                        or type(binding.get("ledger_version")) is not int
                        or binding.get("new_enabled") is not True
                        or type(receipt) is not dict
                        or receipt.get("state") != "ACCEPTED"
                        or not isinstance(receipt.get("order_id"), str)
                        or receipt.get("version") != binding.get("ledger_version")
                        or binding.get("receipt_hash") != _fingerprint(receipt)
                        or not isinstance(binding.get("ledger_state_hash"), str)
                    ):
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_RECOVERY_FAILED", "persisted manual order binding is inconsistent"
                        )
                    mutations.append((handle_seq, binding["ledger_version"], binding["ledger_state_hash"]))
                    recorded_manual_keys.add(binding["control_key"])
                    recorded_manual_receipts[binding["control_key"]] = receipt
                    continue
                if action in {"CANCEL_ORDER", "REPLACE_ORDER"}:
                    if (set(body) != {"receipt", "binding"}
                            or binding.get("session_id") != meta["session_id"]
                            or binding.get("profile_binding") != meta["profile_binding"]
                            or binding.get("account_id") != meta["account_id"]
                            or binding.get("mode") != "PAPER"
                            or type(binding.get("control_key")) is not str
                            or type(binding.get("ledger_version")) is not int
                            or type(binding.get("new_enabled")) is not bool
                            or type(receipt) is not dict
                            or receipt.get("version") != binding["ledger_version"]
                            or binding.get("receipt_hash") != _fingerprint(receipt)
                            or type(binding.get("ledger_state_hash")) is not str):
                        raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED",
                                                      "persisted lifecycle binding is inconsistent")
                    command_key = binding["control_key"]
                    proof = self._coordinator.reconcile_order_lifecycle(command_key)
                    request = self._lifecycle_request(proof["request"])
                    if request["action"] != action or proof["receipt"] != receipt:
                        raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED",
                                                      "lifecycle handle differs from its exact Ledger command")
                    self._confirmed_commands[command_key] = (_fingerprint(request), receipt)
                    recorded_lifecycle_keys.add(command_key)
                    mutations.append((handle_seq, binding["ledger_version"], binding["ledger_state_hash"]))
                    continue
                expected_enabled = action == "resume"
                control_receipt = receipt if expected_enabled else receipt.get("control") if type(receipt) is dict else None
                if (
                    binding.get("session_id") != meta["session_id"]
                    or binding.get("profile_binding") != meta["profile_binding"]
                    or binding.get("account_id") != meta["account_id"]
                    or binding.get("mode") != "PAPER"
                    or action not in {"pause", "stop", "resume"}
                    or not isinstance(binding.get("control_key"), str)
                    or type(binding.get("ledger_version")) is not int
                    or binding.get("new_enabled") is not expected_enabled
                    or type(receipt) is not dict
                    or binding.get("receipt_hash") != _fingerprint(receipt)
                    or type(control_receipt) is not dict
                    or control_receipt.get("action") != action
                    or control_receipt.get("new_enabled") is not expected_enabled
                    or type(control_receipt.get("version")) is not int
                    or binding.get("ledger_version") < control_receipt.get("version")
                    or not isinstance(binding.get("ledger_state_hash"), str)
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "persisted control binding is inconsistent"
                    )
                mutations.append((handle_seq, binding["ledger_version"], binding["ledger_state_hash"]))
            for body, binding, handle_seq in confirmations:
                receipt, evidence = body.get("receipt"), body.get("event_evidence")
                if (
                    binding.get("session_id") != meta["session_id"]
                    or binding.get("profile_binding") != meta["profile_binding"]
                    or binding.get("account_id") != meta["account_id"]
                    or binding.get("mode") != "PAPER"
                    or not isinstance(binding.get("command_key"), str)
                    or not isinstance(binding.get("order_id"), str)
                    or type(evidence) is not dict
                    or binding.get("event_evidence_hash") != _fingerprint(evidence)
                    or type(receipt) is not dict
                    or binding.get("receipt_hash") != _fingerprint(receipt)
                    or type(binding.get("ledger_version")) is not int
                    or receipt.get("version") != binding.get("ledger_version")
                    or not isinstance(binding.get("ledger_state_hash"), str)
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "persisted confirmation binding is inconsistent"
                    )
                try:
                    command = self._ledger.command_receipt(binding["command_key"])
                    command_request = command.get("request") if type(command) is dict else None
                    command_payload = (
                        command_request.get("payload") if type(command_request) is dict else None
                    )
                    action = command.get("action") if type(command) is dict else None
                    if (
                        command.get("status") != "COMMITTED"
                        or action not in {"CONFIRM", "CONFIRM_PHASE_V2"}
                        or command.get("result") != receipt
                        or type(command_request) is not dict
                        or type(command_payload) is not dict
                        or command_request.get("expected_version") + 1 != binding["ledger_version"]
                        or command_payload.get("order_id") != binding["order_id"]
                    ):
                        raise ValueError("confirmation receipt differs from Ledger command")
                    if action == "CONFIRM_PHASE_V2":
                        terminal_v2 = (
                            type(command_payload.get("evidence")) is dict
                            and set(command_payload["evidence"]) == {
                                "canonical_terminal_request", "canonical_terminal_evidence",
                            }
                        )
                        if terminal_v2:
                            expected_payload = self._ledger.phase_terminal_expected_payload_v2(
                                binding["order_id"], None,
                                expected_version=command_request["expected_version"],
                                command_key=binding["command_key"],
                            )
                            expected_phase_keys = frozenset({
                                "action", "order_id", "evidence", "phase_terminal_v2",
                                "phase_manifest_digest", "execution_policy_digest",
                            })
                            if (
                                frozenset(command_payload) != expected_phase_keys
                                or command_payload.get("evidence") != evidence
                                or expected_payload != command_payload
                            ):
                                raise ValueError("/13 terminal evidence differs from Ledger command")
                        else:
                            expected_payload = self._ledger.phase_expected_payload_v2(
                                binding["order_id"], None,
                                expected_version=command_request["expected_version"],
                                command_key=binding["command_key"],
                            )
                            expected_phase_keys = {
                                frozenset({
                                    "action", "order_id", "evidence", "phase_commit_v2",
                                    "phase_manifest_digest", "execution_policy_digest",
                                }),
                                frozenset({
                                    "action", "order_id", "evidence", "phase_commit_v2",
                                    "phase_terminal_v2", "phase_manifest_digest",
                                    "execution_policy_digest",
                                }),
                            }
                            if (
                                frozenset(command_payload) not in expected_phase_keys
                                or command_payload.get("evidence") != evidence
                                or expected_payload.get("evidence") != evidence
                                or expected_payload.get("phase_commit_v2") != command_payload.get("phase_commit_v2")
                                or expected_payload.get("phase_terminal_v2") != command_payload.get("phase_terminal_v2")
                                or expected_payload.get("phase_manifest_digest") != command_payload.get("phase_manifest_digest")
                                or expected_payload.get("execution_policy_digest") != command_payload.get("execution_policy_digest")
                            ):
                                raise ValueError("/9 confirmation evidence/terminal differs from Ledger command")
                    elif "phase_commit" in command_payload:
                        if (
                            set(command_payload) != {"action", "order_id", "evidence", "phase_commit"}
                            or command_payload.get("evidence") != evidence
                        ):
                            raise ValueError("phase confirmation evidence differs from Ledger command")
                    elif self._ledger.requires_phase_resolution(binding["order_id"]):
                        raise ValueError("/8 confirmation used the legacy raw path")
                except Exception as exc:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "ledger state rolled back or diverged: persisted confirmation has no matching Ledger command",
                    ) from exc
                request_hash = _fingerprint({"order_id": binding["order_id"], "event_evidence": evidence})
                self._confirmed_commands[binding["command_key"]] = (request_hash, receipt)
                mutations.append((handle_seq, binding["ledger_version"], binding["ledger_state_hash"]))
            for body, binding, handle_seq in expirations:
                receipt = body.get("receipt")
                if (
                    set(body) != {"receipt", "binding"}
                    or binding.get("session_id") != meta["session_id"]
                    or binding.get("profile_binding") != meta["profile_binding"]
                    or binding.get("account_id") != meta["account_id"]
                    or binding.get("mode") != "PAPER"
                    or not isinstance(binding.get("command_key"), str)
                    or not isinstance(binding.get("order_id"), str)
                    or type(receipt) is not dict
                    or not _expiration_receipt_matches_current_order(
                        self._ledger.snapshot(), binding.get("order_id"), receipt
                    )
                    or binding.get("receipt_hash") != _fingerprint(receipt)
                    or type(binding.get("ledger_version")) is not int
                    or receipt.get("version") != binding.get("ledger_version")
                    or not isinstance(binding.get("ledger_state_hash"), str)
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "persisted expiration binding is inconsistent",
                    )
                request_hash = _fingerprint(
                    {"action": "EXPIRE_UNFILLED", "order_id": binding["order_id"]}
                )
                self._confirmed_commands[binding["command_key"]] = (request_hash, receipt)
                recorded_expiration_keys.add(binding["command_key"])
                mutations.append(
                    (handle_seq, binding["ledger_version"], binding["ledger_state_hash"])
                )

            manual_plans = self._coordinator.manual_order_plans()
            plans_by_key = {}
            for plan in manual_plans:
                command_key = plan["command_key"]
                if command_key in plans_by_key:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "manual order command has multiple durable plans",
                    )
                plans_by_key[command_key] = plan
            for command_key, receipt in recorded_manual_receipts.items():
                plan = plans_by_key.get(command_key)
                if plan is None:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "persisted manual receipt has no exact coordinator plan",
                    )
                proof = self._coordinator.reconcile_manual_order(command_key)
                if (
                    proof.get("receipt") != receipt
                    or proof.get("request") != plan["request"]
                    or proof.get("expected_version") != plan["expected_version"]
                    or receipt.get("version") != plan["expected_version"] + 1
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "persisted manual receipt does not match its durable plan",
                    )
                self._confirmed_commands[command_key] = (
                    _fingerprint(plan["request"]), receipt
                )

            # A standalone manual accept can commit immediately before its
            # session CONTROL handle is written.  Reconcile only an existing
            # exact ledger receipt; a plan at the current expected version is
            # never authority to perform the first accept during recovery.
            # Completed maintenance handles are financial predecessors too;
            # validate them before reconciling a later missing lifecycle handle.
            self._restore_round_attributions(rows, mutations, repair_prepared=False, completed_only=True)
            ledger_state = self._ledger.snapshot()
            explained_versions = {meta["initial_ledger_version"]}
            explained_versions.update(version for _seq, version, _hash in mutations)
            close_child_keys = {
                child.get("command_key")
                for close_plan, _binding in close_plans
                for item in close_plan.get("items", ())
                for child in item.get("children", ())
                if type(child) is dict and isinstance(child.get("command_key"), str)
            }
            for plan in manual_plans:
                command_key = plan["command_key"]
                if command_key in recorded_manual_keys or command_key in close_child_keys:
                    continue
                try:
                    proof = self._coordinator.reconcile_manual_order(command_key)
                except LedgerError as exc:
                    if str(exc) == "MANUAL_ORDER_RECEIPT_NOT_FOUND":
                        continue
                    raise
                receipt = proof.get("receipt") if type(proof) is dict else None
                expected = proof.get("expected_version") if type(proof) is dict else None
                if (type(proof) is dict and proof.get("request") == plan["request"]
                        and type(receipt) is dict and receipt.get("state") == "ACCEPTED"
                        and expected == plan["expected_version"]
                        and _receipt_in_initial_session_state(receipt, expected, meta)):
                    # A strategy rebind incorporates prior commands into its
                    # verified base state. Their old handles remain archived;
                    # never recreate them as new-session financial mutations.
                    self._confirmed_commands[command_key] = (_fingerprint(plan["request"]), receipt)
                    continue
                if (
                    proof.get("request") != plan["request"]
                    or type(receipt) is not dict
                    or receipt.get("state") != "ACCEPTED"
                    or type(expected) is not int
                    or expected != plan["expected_version"]
                    or receipt.get("version") != expected + 1
                    or expected not in explained_versions
                    or ledger_state["version"] != receipt["version"]
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "unanchored manual order does not immediately follow an explained ledger version",
                    )
                self._session_store.record_control(
                    action="MANUAL_ORDER",
                    control_key=command_key,
                    receipt=receipt,
                    ledger_state=ledger_state,
                )
                _meta, repaired_rows = self._session_store.load()
                repaired_seq = next(
                    seq for key, kind, _body, _hash, seq in repaired_rows
                    if key == "control:MANUAL_ORDER:" + command_key and kind == "CONTROL"
                )
                self._confirmed_commands[command_key] = (
                    _fingerprint(plan["request"]), receipt
                )
                mutations.append(
                    (repaired_seq, receipt["version"], _anchor_digest(ledger_state))
                )
                explained_versions.add(receipt["version"])
                recorded_manual_keys.add(command_key)

            # An expiry can commit in the ledger immediately before its
            # session handle is written.  Repair only an exact jobs-plan plus
            # exact ledger receipt whose pre-version is already explained and
            # whose post-version is the current authoritative ledger state.
            ledger_state = self._ledger.snapshot()
            explained_versions = {meta["initial_ledger_version"]}
            explained_versions.update(version for _seq, version, _hash in mutations)
            for plan in self._coordinator.expiration_plans():
                command_key = plan["command_key"]
                if command_key in recorded_expiration_keys:
                    continue
                try:
                    proof = self._coordinator.reconcile_expiration(
                        command_key, plan["order_id"]
                    )
                except LedgerError as exc:
                    if str(exc) in {
                        "EXPIRATION_RECEIPT_NOT_FOUND", "VERSION_CONFLICT",
                        "ORDER_NOT_PENDING",
                    }:
                        continue
                    raise
                receipt = proof.get("receipt") if type(proof) is dict else None
                executed_version = (
                    proof.get("executed_version") if type(proof) is dict else None
                )
                proof_lineage = proof.get("lineage") if type(proof) is dict else None
                if (type(proof) is dict and proof_lineage == plan.get("lineage")
                        and executed_version in {
                            item.get("version") for item in plan.get("lineage", ())
                            if type(item) is dict
                        }
                        and _expiration_receipt_matches_current_order(
                            ledger_state, plan.get("order_id"), receipt,
                        )
                        and _receipt_in_initial_session_state(receipt, executed_version, meta)):
                    self._confirmed_commands[command_key] = (
                        _fingerprint({"action": "EXPIRE_UNFILLED", "order_id": plan["order_id"]}), receipt,
                    )
                    continue
                if (
                    type(proof) is not dict
                    or proof_lineage != plan.get("lineage")
                    or type(executed_version) is not int
                    or executed_version not in {
                        item.get("version")
                        for item in plan.get("lineage", ())
                        if type(item) is dict
                    }
                    or type(receipt) is not dict
                    or not _expiration_receipt_matches_current_order(
                        ledger_state, plan.get("order_id"), receipt
                    )
                    or type(receipt.get("version")) is not int
                    or receipt["version"] != executed_version + 1
                    or executed_version not in explained_versions
                    or ledger_state["version"] != receipt["version"]
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "unanchored expiration does not immediately follow an explained ledger version",
                    )
                self._session_store.record_expiration(
                    command_key=command_key,
                    order_id=plan["order_id"],
                    receipt=receipt,
                    ledger_state=ledger_state,
                )
                _meta, repaired_rows = self._session_store.load()
                repaired_seq = next(
                    seq for key, kind, _body, _hash, seq in repaired_rows
                    if key == "expiration:" + command_key and kind == "EXPIRATION"
                )
                request_hash = _fingerprint(
                    {"action": "EXPIRE_UNFILLED", "order_id": plan["order_id"]}
                )
                self._confirmed_commands[command_key] = (request_hash, receipt)
                mutations.append(
                    (repaired_seq, receipt["version"], _anchor_digest(ledger_state))
                )
                explained_versions.add(receipt["version"])
                recorded_expiration_keys.add(command_key)

            # A lifecycle command can commit before its session handle. Reuse
            # the manual/expiry repair rule: exact receipt, explained preceding
            # version, current post-state; never execute a saved plan here.
            ledger_state = self._ledger.snapshot()
            explained_versions = {meta["initial_ledger_version"]}
            explained_versions.update(version for _seq, version, _hash in mutations)
            for plan in self._coordinator.order_lifecycle_plans():
                command_key = plan["command_key"]
                if command_key in recorded_lifecycle_keys:
                    continue
                try:
                    proof = self._coordinator.reconcile_order_lifecycle(command_key)
                except LedgerError as exc:
                    if exc.code == "ORDER_LIFECYCLE_RECEIPT_NOT_FOUND":
                        continue
                    raise
                receipt, expected = proof["receipt"], proof["expected_version"]
                if (proof["request"] == plan["request"]
                        and _receipt_in_initial_session_state(receipt, expected, meta)):
                    request = self._lifecycle_request(proof["request"])
                    self._confirmed_commands[command_key] = (_fingerprint(request), receipt)
                    continue
                if (proof["request"] != plan["request"] or expected not in explained_versions
                        or ledger_state["version"] != receipt["version"]
                        or ledger_state["hard_lock"] or ledger_state.get("timing_pending")):
                    raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED",
                                                  "unanchored lifecycle command lacks an exact current anchor")
                request = self._lifecycle_request(proof["request"])
                repair = dict(action=request["action"], control_key=command_key,
                              receipt=receipt, ledger_state=ledger_state)
                if repair_prepared:
                    self._session_store.record_control(**repair)
                    _meta, repaired_rows = self._session_store.load()
                    repaired_seq = next(seq for key, kind, _body, _hash, seq in repaired_rows
                                        if key == "control:" + request["action"] + ":" + command_key
                                        and kind == "CONTROL")
                    mutations.append((repaired_seq, receipt["version"], _anchor_digest(ledger_state)))
                else:
                    # Preflight has not authorized the session repair yet. This
                    # queue carries a verified read, not a durable session row.
                    self._pending_lifecycle_recovery_repairs.append(repair)
                self._confirmed_commands[command_key] = (_fingerprint(request), receipt)
                recorded_lifecycle_keys.add(command_key)

            # A manual child can commit in the ledger immediately before its
            # session receipt is recorded.  The exact ledger command is not
            # sufficient by itself: its expected version must immediately
            # follow an independently durable session anchor (or an earlier
            # exact child recovered in this pass).  This rejects an exact child
            # preceded by an unexplained raw ledger mutation.
            if close_plans:
                from aq_next.execution.close_available import (
                    flatten_children,
                    read_exact_manual_proof,
                )

                ledger_state = self._ledger.snapshot()
                explained_versions = {meta["initial_ledger_version"]}
                explained_versions.update(version for _seq, version, _hash in mutations)
                missing: list[tuple[int, dict, dict, dict]] = []
                for close_plan, _plan_binding in close_plans:
                    for child in flatten_children(close_plan):
                        child_key = child["command_key"]
                        if child_key in recorded_manual_keys:
                            continue
                        proof = read_exact_manual_proof(
                            self._coordinator, child, close_plan
                        )
                        if proof is None:
                            continue
                        receipt = proof["receipt"]
                        missing.append((receipt.get("version", -1), close_plan, child, proof))
                for _version, close_plan, child, proof in sorted(missing, key=lambda item: item[0]):
                    child_key = child["command_key"]
                    receipt = proof["receipt"]
                    expected = proof.get("expected_version")
                    version = receipt.get("version")
                    if (
                        type(expected) is not int
                        or type(version) is not int
                        or version != expected + 1
                        or expected not in explained_versions
                        or expected < close_plan.get("initial_ledger_version", expected)
                    ):
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_RECOVERY_FAILED",
                            "unanchored close child does not immediately follow an explained ledger version",
                        )
                    explained_versions.add(version)
                    if version != ledger_state.get("version"):
                        # A later durable session mutation remains the account
                        # anchor.  The exact historical receipt is read from the
                        # verified ledger command/audit chain on every replay;
                        # do not append a newer session handle that falsely
                        # claims this old version is the current account state.
                        if not mutations:
                            raise ApplicationRuntimeError(
                                "PAPER_SESSION_RECOVERY_FAILED",
                                "historical close child has no later durable session anchor",
                            )
                        _seq, anchored_version, anchored_hash = max(
                            mutations, key=lambda item: item[0]
                        )
                        if not _anchor_matches(ledger_state, anchored_version, anchored_hash):
                            raise ApplicationRuntimeError(
                                "PAPER_SESSION_RECOVERY_FAILED",
                                "ledger diverged after an exact historical close child",
                            )
                        continue
                    self._session_store.record_control(
                        action="MANUAL_ORDER",
                        control_key=child_key,
                        receipt=receipt,
                        ledger_state=ledger_state,
                    )
                    _meta, repaired_rows = self._session_store.load()
                    repaired_seq = next(
                        seq
                        for key, kind, _body, _hash, seq in repaired_rows
                        if key == "control:MANUAL_ORDER:" + child_key
                        and kind == "CONTROL"
                    )
                    mutations.append(
                        (
                            repaired_seq,
                            ledger_state["version"],
                            _anchor_digest(ledger_state),
                        )
                    )
                    recorded_manual_keys.add(child_key)
            for (result_id, instrument_id), (request, expected, _prepared_hash) in self._prepared_acceptances.items():
                if (result_id, instrument_id) in self._accepted_intents:
                    continue
                result = self._recovered_results[result_id]
                prepared_binding = next(
                    binding for _body, binding, _hash, _seq in prepared_acceptances
                    if binding["result_id"] == result_id and binding["instrument_id"] == instrument_id
                )
                try:
                    causality = _research_causality_kwargs(
                        result, self._result_snapshot_bindings[result_id]
                    )
                    receipt = self._coordinator.reconcile_intent(
                        result.intent_for(instrument_id), target_date=prepared_binding["target_date"],
                        policy_id=prepared_binding["policy_id"], calendar_id=prepared_binding["calendar_id"],
                        expected_version=expected,
                        require_durable_order_receipt=True,
                        **causality,
                    )
                except LedgerError as exc:
                    if str(exc) in {"INTENT_RECEIPT_NOT_FOUND", "VERSION_CONFLICT"}:
                        continue
                    raise
                intent = result.intent_for(instrument_id)
                try:
                    raw_receipt, sizing = _split_acceptance_receipt(receipt, intent)
                except ApplicationRuntimeError:
                    raise
                command_version = raw_receipt.get("version")
                if command_version is not None and (
                    type(command_version) is not int or command_version != expected + 1
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED", "reconciled acceptance version is invalid"
                    )
                ledger_state = self._ledger.snapshot() if command_version is not None else None
                if ledger_state is not None and ledger_state["version"] != command_version:
                    if not mutations:
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_RECOVERY_FAILED", "unanchored ledger advancement follows prepared acceptance"
                        )
                    _seq, anchored_version, anchored_hash = max(mutations, key=lambda item: item[0])
                    if not _anchor_matches(ledger_state, anchored_version, anchored_hash):
                        raise ApplicationRuntimeError(
                            "PAPER_SESSION_RECOVERY_FAILED", "ledger diverged while reconciling prepared acceptance"
                        )
                    ledger_state = None
                repair = {
                    "result": result, "instrument_id": instrument_id,
                    "target_date": prepared_binding["target_date"],
                    "policy_id": prepared_binding["policy_id"],
                    "calendar_id": prepared_binding["calendar_id"],
                    "acceptance_request": request, "expected_version": expected,
                    "command_version": command_version, "receipt": raw_receipt,
                    "sizing": sizing,
                    "ledger_state": ledger_state,
                }
                if repair_prepared:
                    self._session_store.record_acceptance(**repair)
                    _meta, updated_rows = self._session_store.load()
                    final_seq = next(
                        seq for key, kind, _body, _hash, seq in updated_rows
                        if key == "acceptance:" + result_id + ":" + instrument_id
                        and kind == "ACCEPTANCE"
                    )
                else:
                    self._pending_recovery_repairs.append(repair)
                    final_seq = next(
                        seq for _body, binding, _hash, seq in prepared_acceptances
                        if binding["result_id"] == result_id
                        and binding["instrument_id"] == instrument_id
                    )
                self._accepted_intents[(result_id, instrument_id)] = (request, expected)
                if command_version is not None:
                    expected_versions[result_id] = command_version
                    self._result_expected_versions[result_id] = command_version
                    if ledger_state is not None:
                        mutations.append((final_seq, command_version, _anchor_digest(ledger_state)))
            self._restore_round_attributions(rows, mutations, repair_prepared=repair_prepared)
            if mutations:
                _latest_seq, self._anchored_ledger_version, self._anchored_ledger_state_hash = max(
                    mutations, key=lambda item: item[0]
                )
            if self._pending_lifecycle_recovery_repairs:
                pending_state = self._pending_lifecycle_recovery_repairs[-1]["ledger_state"]
                self._anchored_ledger_version = pending_state["version"]
                self._anchored_ledger_state_hash = _anchor_digest(pending_state)
            if self._pending_attribution_recovery_repairs:
                pending = self._pending_attribution_recovery_repairs[-1]
                self._anchored_ledger_version = pending["expected_version"] + 1
                self._anchored_ledger_state_hash = self._coordinator.reconcile_round_attribution(pending["command_key"])["ledger_state_hash"]
            ledger_state = self._ledger.snapshot()
            if (
                ledger_state["version"] != self._anchored_ledger_version
                or not _anchor_matches(ledger_state, self._anchored_ledger_version, self._anchored_ledger_state_hash)
            ):
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_RECOVERY_FAILED", "ledger state rolled back or diverged from its latest durable handle"
                )
            if self._pending_lifecycle_recovery_repairs or self._pending_attribution_recovery_repairs:
                self._session_store.note_provisional_ledger_state(ledger_state)
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PAPER_SESSION_RECOVERY_FAILED", "Paper session handles could not be verified"
            ) from exc

    def _restore_round_attributions(self, rows, mutations, *, repair_prepared, completed_only=False):
        from aq_next.execution.round_attribution import validate_attribution_handle
        prepared_rows = sorted((row for row in rows if row[1] == "ROUND_ATTRIBUTION_PREPARED"), key=lambda row: row[4])
        final_rows = {row[0]: row for row in rows if row[1] == "ROUND_ATTRIBUTION"}
        matched = set()
        for prepared in prepared_rows:
            binding = validate_attribution_handle(prepared, self._session_metadata)
            final = final_rows.get("round-attribution:" + binding["command_key"])
            if (completed_only and final is None) or (not completed_only and final is not None):
                continue
            prior = max((item for item in mutations if item[0] < prepared[4]), key=lambda item: item[0],
                        default=(0, self._session_metadata["initial_ledger_version"],
                                 self._session_metadata["initial_ledger_state_hash"]))
            if (prior[1] != binding["expected_version"] or prior[2] != binding["before_state_hash"]):
                raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED", "maintenance preparation lacks an explained financial predecessor")
            source, key = prepared[2]["proof"], binding["command_key"]
            self._verified_round_source(source)
            receipt = self._ledger.command_receipt(key)
            if receipt["status"] == "ABSENT" and final is None:
                continue  # A plan/preparation is not a financial commit.
            proof = self._coordinator.reconcile_round_attribution(key)
            if (proof["proof"] != source or proof["expected_version"] != binding["expected_version"]
                    or proof["before_state_hash"] != binding["before_state_hash"]):
                raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED", "maintenance request does not match its preparation")
            if final is not None:
                final_binding = validate_attribution_handle(final, self._session_metadata, prepared=prepared)
                if (final[2]["receipt"] != proof["receipt"] or final_binding["ledger_state_hash"] != proof["ledger_state_hash"]):
                    raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED", "maintenance final handle does not match its committed receipt")
                matched.add(final[0])
                mutations.append((final[4], proof["receipt"]["version"], proof["ledger_state_hash"]))
            else:
                repair = dict(command_key=key, proof=source, expected_version=binding["expected_version"],
                              prepared_binding_hash=prepared[3], receipt=proof["receipt"])
                if repair_prepared:
                    self._finish_round_attribution(repair)
                    _meta, repaired = self._session_store.load()
                    final_seq = next(row[4] for row in repaired if row[0] == "round-attribution:" + key)
                    mutations.append((final_seq, proof["receipt"]["version"], proof["ledger_state_hash"]))
                else:
                    current = self._ledger.snapshot()
                    if (current["version"] != binding["expected_version"] + 1 or _anchor_digest(current) != proof["ledger_state_hash"]
                            or current["hard_lock"] or current.get("timing_pending")):
                        raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED", "maintenance recovery lacks its exact current poststate")
                    self._pending_attribution_recovery_repairs.append(repair)
        if completed_only and set(final_rows) != matched:
            raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED", "maintenance final handle lacks its preparation")

    def _finalize_recovery_repairs(self) -> None:
        """Persist verified PREPARED receipts after the host finishes preflight."""
        while self._pending_recovery_repairs:
            repair = self._pending_recovery_repairs[0]
            self._session_store.record_acceptance(**repair)
            self._pending_recovery_repairs.pop(0)
        had_lifecycle_repairs = bool(self._pending_lifecycle_recovery_repairs)
        while self._pending_lifecycle_recovery_repairs:
            repair = self._pending_lifecycle_recovery_repairs[0]
            current = self._ledger.snapshot()
            proof = self._coordinator.reconcile_order_lifecycle(repair["control_key"])
            if (proof["receipt"] != repair["receipt"]
                    or _anchor_digest(current) != _anchor_digest(repair["ledger_state"])
                    or current["version"] != repair["ledger_state"]["version"]
                    or current["hard_lock"] or current.get("timing_pending")):
                raise ApplicationRuntimeError("PAPER_SESSION_RECOVERY_FAILED",
                                              "lifecycle recovery state changed before finalization")
            self._session_store.record_control(**repair)
            self._pending_lifecycle_recovery_repairs.pop(0)
        if had_lifecycle_repairs:
            self._session_store.clear_provisional_ledger_anchor()
        while self._pending_attribution_recovery_repairs:
            with self._session_store.operation_guard(), self._session_store.coordinator_commit_guard():
                self._finish_round_attribution(self._pending_attribution_recovery_repairs[0])
                self._pending_attribution_recovery_repairs.pop(0)
        self._sync_research_feedback()

    @_paper_operation
    def recovered_results(self) -> tuple[RuntimeResearchResult, ...]:
        self._assert_runtime_active()
        return tuple(self._recovered_results.values())

    def _assert_runtime_active(self, *, repair_key: str | tuple[str, ...] | None = None) -> None:
        if self._session_store is not None:
            self._session_store.assert_active(repair_key=repair_key)
            meta, rows = self._session_store.load()
            version = meta["initial_ledger_version"]
            digest = meta["initial_ledger_state_hash"]
            for _key, kind, body, _binding_hash, _seq in rows:
                if kind not in {"ACCEPTANCE", "CONTROL", "CONFIRMATION", "EXPIRATION", "ROUND_ATTRIBUTION"}:
                    continue
                binding = body.get("binding") if type(body) is dict else None
                ledger_version = (
                    binding.get("command_version")
                    if kind == "ACCEPTANCE" and type(binding) is dict
                    else binding.get("ledger_version") if type(binding) is dict else None
                )
                if (
                    type(binding) is dict
                    and type(ledger_version) is int
                    and isinstance(binding.get("ledger_state_hash"), str)
                ):
                    version, digest = ledger_version, binding["ledger_state_hash"]
            state = self._ledger.snapshot()
            actual_anchor = (state["version"], _anchor_digest(state))
            provisional = self._session_store.provisional_ledger_anchor()
            if provisional is not None:
                if actual_anchor != provisional:
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_LEDGER_DIVERGED", "ledger state diverged from a known committed mutation"
                    )
                return
            if not _anchor_matches(state, version, digest):
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_LEDGER_DIVERGED", "ledger state rolled back or diverged from session anchor"
                )
            self._anchored_ledger_version = version
            self._anchored_ledger_state_hash = digest

    def _assert_research_allowed(self, ledger_version: int | None) -> None:
        state = self._ledger.snapshot()
        gate = getattr(self, "_automatic_permit_gate", None)
        permit_reader = getattr(gate, "current_team_recovery_permit", None)
        recovery_permit = permit_reader() if callable(permit_reader) else None
        if recovery_permit is not None:
            self._assert_team_recovery_permit_current(recovery_permit)
            if (state["version"] != ledger_version
                    or state["version"] != recovery_permit.ledger_version
                    or state["new_enabled"] is not False
                    or state["hard_lock"] or state.get("timing_pending")):
                raise ApplicationRuntimeError(
                    "PAPER_SESSION_PAUSED",
                    "recovery research requires the same unlocked paused Paper ledger",
                )
            return
        if state["version"] != ledger_version or not state["new_enabled"] or state["hard_lock"] or state.get("timing_pending"):
            raise ApplicationRuntimeError(
                "PAPER_SESSION_PAUSED", "Paper research requires an explicit active ledger state"
            )

    def _ledger_version(self) -> int:
        return self._ledger.snapshot()["version"]

    @_paper_operation
    def status(self) -> dict:
        self._assert_runtime_active()
        state = self._ledger.snapshot()
        return {
            "mode": "PAPER",
            "strategy_version": self._strategy_version,
            "ledger_capability": True,
            "broker_capability": False,
            "live_capability": False,
            "research_team": self._team_runner is not None,
            "ledger": state,
            "research_feedback": dict(self._research_feedback),
            "session": (
                {
                    "session_id": self._session_metadata["session_id"],
                    "binding_hash": self._session_metadata["binding_hash"],
                    "recovered_result_count": len(self._recovered_results),
                }
                if self._session_metadata is not None else None
            ),
        }

    @_paper_operation
    def read_ledger(self) -> dict:
        self._assert_runtime_active()
        return self._ledger.snapshot()

    @_paper_operation
    def inspect_strategy_switch_snapshot(self) -> dict:
        """Return the exact live positions and old open orders for switch review.

        The Scheduler reservation binds the returned Ledger version and open
        order digest. This projection is read-only: it never cancels an order,
        changes a strategy binding, or mutates the Ledger.
        """
        self._assert_runtime_active()
        state = self._ledger.snapshot()
        if (
            type(state) is not dict
            or type(state.get("account_id")) is not str
            or type(state.get("version")) is not int
            or type(state.get("orders")) is not dict
            or type(state.get("lots")) is not list
            or state.get("hard_lock") is not False
            or state.get("timing_pending")
            or state.get("pending_commit") is not None
        ):
            raise ApplicationRuntimeError(
                "PAPER_STRATEGY_SWITCH_STATE_NOT_READY",
                "the current Ledger snapshot is not safe to review for a strategy switch",
            )
        if state.get("new_enabled") is not True:
            raise ApplicationRuntimeError(
                "PAPER_STRATEGY_SWITCH_STATE_NOT_READY",
                "the Paper Ledger must be active before a strategy switch can be reviewed",
            )

        open_orders = []
        order_bindings = []
        for order_id, order in state["orders"].items():
            if type(order_id) is not str or not order_id or type(order) is not dict:
                raise ApplicationRuntimeError(
                    "PAPER_STRATEGY_SWITCH_STATE_INVALID",
                    "the current Ledger order projection is malformed",
                )
            terms = order.get("terms")
            if type(terms) is not dict:
                raise ApplicationRuntimeError(
                    "PAPER_STRATEGY_SWITCH_STATE_INVALID",
                    "the current Ledger order terms are malformed",
                )
            # Bind order identities and immutable terms. Fill progress and
            # terminal state may advance between approval and the next task;
            # those changes do not replace the order the user reviewed.
            order_bindings.append({"order_id": order_id, "terms": terms})
            if order.get("state") not in TERMINAL:
                open_orders.append({"order_id": order_id, "order": order})
        open_orders.sort(key=lambda item: item["order_id"])
        order_bindings.sort(key=lambda item: item["order_id"])
        positions = state["lots"]
        if any(type(lot) is not dict for lot in positions):
            raise ApplicationRuntimeError(
                "PAPER_STRATEGY_SWITCH_STATE_INVALID",
                "the current Ledger position projection is malformed",
            )
        positions = sorted(
            positions,
            key=lambda lot: (
                str(lot.get("instrument_id", "")),
                str(lot.get("order_id", "")),
            ),
        )
        return {
            "schema_id": "AQN-PAPER-STRATEGY-SWITCH-SNAPSHOT/1",
            "account_id": state["account_id"],
            "current_strategy_version": self._strategy_version,
            "ledger_version": state["version"],
            "old_order_snapshot_digest": _fingerprint(order_bindings),
            "old_orders": open_orders,
            "positions_digest": _fingerprint(positions),
            "positions": positions,
            "broker_capability": False,
            "live_capability": False,
        }

    @_paper_operation
    def reserve_approved_strategy_switch(
        self, *, paper_application, scheduler, profile_lease, account_id: str,
        command_key: str, preview_ref: str, old_order_disposition: str,
    ) -> dict:
        """Reserve a server-reviewed strategy switch on the original Scheduler.

        The client supplies only the preview reference and its explicit old
        order choice. The exact strategy version, saved content digest,
        account configuration, qualification, and Ledger snapshot come from
        the issued PaperApplication and its bound PaperPresetService cache.
        This method never mutates the Ledger.
        """
        from aq_next.paper_application import (
            PaperApplicationError,
            _preset_digest_hex,
            require_issued_paper_application,
        )
        from aq_next.paper_presets import PaperPresetService
        from aq_next.paper_scheduler import BoundedClock, PaperScheduler, ScheduleManifest
        from aq_next.persistence.profile_lease import ProfileLease

        def refuse(code: str, detail: str):
            raise ApplicationRuntimeError(code, detail)

        if (
            self._mode != "PAPER"
            or type(profile_lease) is not ProfileLease
            or profile_lease is not self.profile_lease
            or type(account_id) is not str or not account_id
            or type(command_key) is not str or not command_key
            or type(preview_ref) is not str
            or not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", preview_ref)
            or type(old_order_disposition) is not str
            or old_order_disposition not in {
                "KEEP_OLD_ORDERS", "CANCEL_PENDING_OLD_ORDERS",
            }
        ):
            refuse("PAPER_STRATEGY_SWITCH_REQUEST_INVALID", "switch request identity is invalid")
        try:
            if require_issued_paper_application(paper_application) is not paper_application:
                raise ValueError("APPLICATION_OWNER_INVALID")
            application_profile = Path(paper_application._profile_dir).resolve(strict=True)
            runtime_profile = self._profile_dir.resolve(strict=True)
            scheduler_profile = Path(scheduler.profile_dir).resolve(strict=True)
        except Exception as exc:
            refuse("PAPER_STRATEGY_SWITCH_OWNER_BINDING_INVALID", "issued Paper owners are unavailable")
        if (
            type(scheduler) is not PaperScheduler
            or getattr(paper_application, "_runtime", None) is not self
            or getattr(paper_application, "_scheduler", None) is not scheduler
            or getattr(paper_application, "_profile_lease", None) is not profile_lease
            or getattr(scheduler, "_profile_lease", None) is not profile_lease
            or getattr(self, "_emergency_control_owner", None) is not scheduler
            or application_profile != runtime_profile
            or scheduler_profile != runtime_profile
            or profile_lease.profile_root.resolve(strict=True) != runtime_profile
            or getattr(paper_application._spec, "account_id", None) != account_id
            or self._ledger.snapshot().get("account_id") != account_id
        ):
            refuse("PAPER_STRATEGY_SWITCH_OWNER_BINDING_INVALID", "Runtime, Scheduler, account, or Lease differs")
        try:
            self._assert_runtime_active()
            self._assert_emergency_stop_clear()
            paper_application._assert_preset_activation_ready()
        except Exception as exc:
            code = getattr(exc, "code", None)
            refuse(
                code if type(code) is str else "PAPER_STRATEGY_SWITCH_NOT_READY",
                "the original Paper activation owner is not ready",
            )

        service = getattr(paper_application, "_paper_preset_service", None)
        if (
            type(service) is not PaperPresetService
            or getattr(service, "_application", None) is not paper_application
            or getattr(service, "_profile_lease", None) is not profile_lease
            or getattr(service, "_account_id", None) != account_id
            or getattr(service, "_profile", None) != runtime_profile
        ):
            refuse("PAPER_STRATEGY_SWITCH_PRESET_OWNER_INVALID", "the bound preset owner differs")

        with paper_application._lock, service._lock:
            if paper_application._closed or paper_application._closing:
                refuse("PAPER_APPLICATION_CLOSED", "the Paper application is closing")
            cached = service._previews.get(preview_ref)
            if (
                type(cached) is not dict
                or type(cached.get("created_monotonic")) not in {int, float}
                or monotonic() - cached["created_monotonic"] > 180.0
            ):
                refuse("PAPER_PRESET_PREVIEW_REF_EXPIRED", "the reviewed activation preview expired")

            cached_record = cached.get("record")
            cached_snapshot = cached.get("strategy_switch_snapshot")
            cached_identity = cached.get("strategy_identity")
            options = cached.get("old_order_disposition_options")
            cached_target = cached.get("activation_target")
            if (
                not isinstance(cached_record, Mapping)
                or not isinstance(cached_snapshot, Mapping)
                or not isinstance(cached_identity, Mapping)
                or type(options) not in {list, tuple}
                or len(options) != 2
                or any(type(item) is not str for item in options)
                or set(options) != {"KEEP_OLD_ORDERS", "CANCEL_PENDING_OLD_ORDERS"}
                or old_order_disposition not in options
                or not isinstance(cached_target, Mapping)
                or cached_snapshot.get("schema_id")
                != "AQN-PAPER-STRATEGY-SWITCH-SNAPSHOT/1"
                or cached_snapshot.get("account_id") != account_id
                or type(cached_snapshot.get("ledger_version")) is not int
                or cached_snapshot["ledger_version"] < 0
                or _preset_digest_hex(cached_snapshot.get("old_order_snapshot_digest")) is None
                or _preset_digest_hex(cached_snapshot.get("positions_digest")) is None
                or type(cached_snapshot.get("old_orders")) is not list
                or type(cached_snapshot.get("positions")) is not list
                or cached_snapshot.get("broker_capability") is not False
                or cached_snapshot.get("live_capability") is not False
                or cached_identity.get("schema_id")
                != "AQN-STRATEGY-WORKSPACE-SAVED-VERSION/1"
            ):
                refuse(
                    "PAPER_STRATEGY_SWITCH_PREVIEW_INVALID",
                    "the server-side preview does not bind a reviewed strategy and old-order choice",
                )

            preset_digest = _preset_digest_hex(cached_record.get("preset_digest"))
            if preset_digest is None:
                refuse("PAPER_STRATEGY_SWITCH_PREVIEW_INVALID", "the preview preset digest is invalid")
            try:
                service._assert_live_binding()
                record = service._get_record(
                    cached_record.get("preset_digest"), include_derivation_context=False,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                refuse(
                    code if type(code) is str else "PAPER_PRESET_ARCHIVE_UNAVAILABLE",
                    "the exact executable preset could not be reloaded",
                )
            if (
                type(record) is not dict
                or record.get("preset_digest") != cached_record.get("preset_digest")
                or record.get("preset_id") != cached_record.get("preset_id")
                or record.get("preset_version") != cached_record.get("preset_version")
                or record.get("account_id") != account_id
            ):
                refuse("PAPER_STRATEGY_SWITCH_PRESET_CHANGED", "the reviewed preset changed")

            identity_reader = getattr(service._workspace, "read_saved_strategy_version", None)
            target_strategy_version = record.get("strategy_version")
            if not callable(identity_reader) or type(target_strategy_version) is not str:
                refuse("PAPER_STRATEGY_SWITCH_STRATEGY_OWNER_UNAVAILABLE", "saved strategy identity is unavailable")
            try:
                identity = identity_reader(target_strategy_version)
            except Exception as exc:
                code = getattr(exc, "code", None)
                refuse(
                    code if type(code) is str else "PAPER_STRATEGY_SWITCH_STRATEGY_IDENTITY_INVALID",
                    "the saved StrategyWorkspace version could not be verified",
                )
            strategy_digest = (
                identity.get("strategy_digest") if isinstance(identity, Mapping) else None
            )
            if (
                not isinstance(identity, Mapping)
                or identity.get("schema_id") != "AQN-STRATEGY-WORKSPACE-SAVED-VERSION/1"
                or identity.get("strategy_version") != target_strategy_version
                or type(strategy_digest) is not str
                or not _SHA256_LOWER.fullmatch(strategy_digest)
                or cached_identity.get("strategy_version") != target_strategy_version
                or cached_identity.get("strategy_digest") != strategy_digest
            ):
                refuse("PAPER_STRATEGY_SWITCH_STRATEGY_IDENTITY_INVALID", "the reviewed strategy version changed")

            wrapper = record.get("account_configuration")
            target_configuration = wrapper.get("body") if isinstance(wrapper, Mapping) else None
            configuration_digest = (
                _preset_digest_hex(wrapper.get("digest"))
                if isinstance(wrapper, Mapping) else None
            )
            if (
                type(target_configuration) is not dict
                or target_configuration.get("account_id") != account_id
                or target_configuration.get("strategy_version") != target_strategy_version
                or configuration_digest is None
            ):
                refuse("PAPER_STRATEGY_SWITCH_PRESET_INVALID", "the target configuration differs from its strategy")

            preview_snapshot = {
                "account_id": cached_snapshot.get("account_id"),
                "current_strategy_version": cached_snapshot.get("current_strategy_version"),
                "ledger_version": cached_snapshot.get("ledger_version"),
                "old_order_snapshot_digest": cached_snapshot.get("old_order_snapshot_digest"),
                "positions_digest": cached_snapshot.get("positions_digest"),
            }
            current_snapshot = self.inspect_strategy_switch_snapshot()
            if (
                preview_snapshot["account_id"] != account_id
                or preview_snapshot["current_strategy_version"] != self._strategy_version
                or type(preview_snapshot["ledger_version"]) is not int
                or preview_snapshot["ledger_version"] != current_snapshot["ledger_version"]
                or _preset_digest_hex(preview_snapshot["old_order_snapshot_digest"])
                != current_snapshot["old_order_snapshot_digest"]
                or _preset_digest_hex(preview_snapshot["positions_digest"])
                != current_snapshot["positions_digest"]
                or target_strategy_version == self._strategy_version
            ):
                refuse("PAPER_STRATEGY_SWITCH_PREVIEW_STALE", "the reviewed Ledger or strategy changed")

            activation_target = paper_application.inspect_preset_activation_target()
            if (
                not isinstance(activation_target, Mapping)
                or activation_target.get("expected_head") != cached_target.get("expected_head")
                or activation_target.get("task_key") != cached_target.get("task_key")
                or activation_target.get("scheduled_for") != cached_target.get("scheduled_for")
                or activation_target.get("schedule_id") != cached_target.get("schedule_id")
                or activation_target.get("manifest_version") != cached_target.get("manifest_version")
                or activation_target.get("manifest_digest") != cached_target.get("manifest_digest")
            ):
                refuse("PRESET_ACTIVATION_PREVIEW_STALE", "the reviewed next Scheduler task changed")

            qualification = service._resources.inspect_preset_qualification(
                application=paper_application,
                profile_lease=profile_lease,
                execution_policy=paper_application._spec.policy,
                preset_record=record,
            )
            cached_qualification = cached.get("qualification")
            if (
                getattr(qualification, "state", None) != "ADMISSIBLE"
                or getattr(cached_qualification, "state", None) != "ADMISSIBLE"
                or getattr(qualification, "preset_digest", None) != record.get("preset_digest")
                or _preset_digest_hex(getattr(qualification, "configuration_digest", None))
                != configuration_digest
                or _preset_digest_hex(getattr(qualification, "evidence_digest", None))
                != _preset_digest_hex(getattr(cached_qualification, "evidence_digest", None))
            ):
                refuse("PAPER_PRESET_PREVIEW_STALE", "the approved preset qualification changed")

            digest_helper = getattr(
                __import__("aq_next.paper_presets", fromlist=["_approved_strategy_switch_request_digest"]),
                "_approved_strategy_switch_request_digest", None,
            )
            if not callable(digest_helper):
                refuse(
                    "PAPER_STRATEGY_SWITCH_REQUEST_DIGEST_UNAVAILABLE",
                    "the approved switch request digest owner is unavailable",
                )
            request_digest = _preset_digest_hex(
                digest_helper(command_key, preview_ref, old_order_disposition)
            )
            expected_head = activation_target.get("expected_head")
            head_digest = (
                _preset_digest_hex(expected_head.get("digest"))
                if isinstance(expected_head, Mapping) else None
            )
            preset_ref = {
                "preset_id": record.get("preset_id"),
                "version": record.get("preset_version"),
            }
            qualification_report_digest = _preset_digest_hex(
                getattr(qualification, "evidence_digest", None)
            )
            if (
                request_digest is None
                or head_digest is None
                or type(expected_head.get("sequence")) is not int
                or type(activation_target.get("task_key")) is not str
                or not activation_target["task_key"]
                or type(preset_ref["preset_id"]) is not str
                or type(preset_ref["version"]) is not int
                or preset_ref["version"] < 1
                or qualification_report_digest is None
            ):
                refuse("PAPER_STRATEGY_SWITCH_PREVIEW_INVALID", "the Scheduler reservation inputs are invalid")

            schedule_body = target_configuration.get("schedule")
            try:
                if type(schedule_body) is not dict:
                    raise ValueError("SCHEDULE_INVALID")
                target_schedule = ScheduleManifest(
                    schedule_id=schedule_body["schedule_id"],
                    version=schedule_body["version"],
                    calendar_id=schedule_body["calendar_id"],
                    trading_days=tuple(schedule_body["trading_days"]),
                    run_times=tuple(schedule_body["run_times"]),
                    window_start=schedule_body["window_start"],
                    window_end=schedule_body["window_end"],
                    freeze_time=schedule_body["freeze_time"],
                    max_lateness_seconds=schedule_body["max_lateness_seconds"],
                    max_clock_uncertainty_seconds=schedule_body["max_clock_uncertainty_seconds"],
                    timezone=schedule_body["timezone"],
                    schema=schedule_body["schema"],
                ).validated()
                successor_manifest = paper_application._preset_successor_schedule(target_schedule)
            except Exception as exc:
                code = getattr(exc, "code", None)
                refuse(
                    code if type(code) is str else "PAPER_PRESET_SCHEDULE_INVALID",
                    "the target preset schedule could not be validated",
                )

            strategy_switch = {
                "schema_id": "AQN-PAPER-APPROVED-STRATEGY-SWITCH/1",
                "strategy_version": target_strategy_version,
                "strategy_digest": strategy_digest,
                "expected_ledger_version": current_snapshot["ledger_version"],
                "old_order_snapshot_digest": current_snapshot["old_order_snapshot_digest"],
                "old_order_disposition": old_order_disposition,
            }

            def activation_guard() -> None:
                paper_application._assert_preset_activation_ready()
                service._assert_live_binding()
                latest_snapshot = self.inspect_strategy_switch_snapshot()
                if (
                    latest_snapshot["ledger_version"] != current_snapshot["ledger_version"]
                    or latest_snapshot["old_order_snapshot_digest"]
                    != current_snapshot["old_order_snapshot_digest"]
                    or latest_snapshot["positions_digest"] != current_snapshot["positions_digest"]
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_STRATEGY_SWITCH_PREVIEW_STALE",
                        "the reviewed Paper Ledger changed before reservation",
                    )
                latest_identity = identity_reader(target_strategy_version)
                if (
                    not isinstance(latest_identity, Mapping)
                    or latest_identity.get("strategy_digest") != strategy_digest
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_STRATEGY_SWITCH_STRATEGY_IDENTITY_INVALID",
                        "the reviewed saved strategy version changed before reservation",
                    )

            reading = self._ledger.clock()
            clock = BoundedClock(
                reading.lower, reading.upper, reading.origin,
                trusted=paper_application._spec.trusted_clock_ready,
            )
            try:
                return scheduler.reserve_next_unclaimed_task(
                    command_key=command_key,
                    expected_head={
                        "sequence": expected_head["sequence"],
                        "digest": head_digest,
                    },
                    expected_task_key=activation_target["task_key"],
                    preset_ref=preset_ref,
                    preset_digest=preset_digest,
                    configuration_digest=configuration_digest,
                    qualification_report_digest=qualification_report_digest,
                    request_digest=request_digest,
                    clock=clock,
                    activation_guard=activation_guard,
                    successor_manifest=successor_manifest,
                    strategy_switch=strategy_switch,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                refuse(
                    code if type(code) is str else "PAPER_STRATEGY_SWITCH_RESERVATION_FAILED",
                    "the original Scheduler could not reserve the reviewed strategy switch",
                )

    @_paper_operation
    def apply_approved_strategy_switch(
        self, activation_binding: Mapping[str, Any], *, paper_application,
        task_key: str, target_configuration_digest: str,
        cancellation_owner=None,
    ) -> dict:
        """Serialize one approved switch against App-owned order controls."""
        from aq_next.paper_application import require_issued_paper_application

        if require_issued_paper_application(paper_application) is not paper_application:
            raise ApplicationRuntimeError(
                "PAPER_STRATEGY_SWITCH_OWNER_BINDING_INVALID",
                "the issued Paper application is unavailable",
            )
        application_lock = getattr(paper_application, "_lock", None)
        if (application_lock is None
                or not callable(getattr(application_lock, "__enter__", None))
                or not callable(getattr(application_lock, "__exit__", None))):
            raise ApplicationRuntimeError(
                "PAPER_STRATEGY_SWITCH_OWNER_BINDING_INVALID",
                "the Paper application operation lock is unavailable",
            )
        # Manual submit/cancel/replace and close controls use this same RLock.
        # Hold it across the final Ledger check, approved old-order handling,
        # and Session rebind so a new order cannot slip in after review.
        with application_lock:
            return self._apply_approved_strategy_switch_under_application_lock(
                activation_binding,
                paper_application=paper_application,
                task_key=task_key,
                target_configuration_digest=target_configuration_digest,
                cancellation_owner=cancellation_owner,
            )

    def _apply_approved_strategy_switch_under_application_lock(
        self, activation_binding: Mapping[str, Any], *, paper_application,
        task_key: str, target_configuration_digest: str,
        cancellation_owner=None,
    ) -> dict:
        """Apply a consumed switch binding before any new-strategy dispatch.

        Existing positions are left in the original Ledger. The approved
        disposition either keeps old orders under their immutable terms or
        cancels only their remaining quantities through the original
        Coordinator. The old Session is archived before the new strategy
        binding is installed.
        """
        from aq_next.paper_application import (
            _preset_digest_hex,
            require_issued_paper_application,
        )
        from aq_next.paper_presets import PaperPresetService
        from aq_next.paper_session import PaperSessionError, PaperSessionStore
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.paper_scheduler import PaperScheduler
        from aq_next.execution.paper_order_cancellation import PaperOrderCancellationOwner

        def refuse(code: str, detail: str):
            raise ApplicationRuntimeError(code, detail)

        if (
            self._mode != "PAPER"
            or type(task_key) is not str or not task_key
            or type(target_configuration_digest) is not str
            or not isinstance(activation_binding, Mapping)
        ):
            refuse("PAPER_STRATEGY_SWITCH_BINDING_INVALID", "task switch binding is malformed")
        try:
            if require_issued_paper_application(paper_application) is not paper_application:
                raise ValueError("APPLICATION_OWNER_INVALID")
        except Exception as exc:
            refuse("PAPER_STRATEGY_SWITCH_OWNER_BINDING_INVALID", "issued Paper application is unavailable")
        lease = getattr(paper_application, "_profile_lease", None)
        scheduler = getattr(paper_application, "_scheduler", None)
        if (
            type(lease) is not ProfileLease
            or lease is not self.profile_lease
            or getattr(paper_application, "_runtime", None) is not self
            or type(scheduler) is not PaperScheduler
            or getattr(self, "_emergency_control_owner", None) is not scheduler
            or getattr(scheduler, "_profile_lease", None) is not lease
        ):
            refuse("PAPER_STRATEGY_SWITCH_OWNER_BINDING_INVALID", "Runtime, Scheduler, or Lease differs")
        try:
            binding = _validate_preset_activation_binding(
                activation_binding, task_key=task_key,
            )
        except ApplicationRuntimeError:
            raise
        switch = binding.get("strategy_switch")
        if not isinstance(switch, Mapping):
            refuse("PAPER_STRATEGY_SWITCH_BINDING_INVALID", "the consumed task has no approved switch")
        target_strategy_version = switch["strategy_version"]
        target_strategy_digest = switch["strategy_digest"]
        disposition = switch["old_order_disposition"]
        target_config_digest = _preset_digest_hex(target_configuration_digest)
        if (
            target_config_digest is None
            or target_config_digest != _preset_digest_hex(binding.get("configuration_digest"))
            or type(self._session_store) is not PaperSessionStore
            or type(self._session_metadata) is not dict
        ):
            refuse("PAPER_STRATEGY_SWITCH_SESSION_BINDING_INVALID", "target config or Session binding differs")

        service = getattr(paper_application, "_paper_preset_service", None)
        if (
            type(service) is not PaperPresetService
            or getattr(service, "_application", None) is not paper_application
            or getattr(service, "_profile_lease", None) is not lease
        ):
            refuse("PAPER_STRATEGY_SWITCH_PRESET_OWNER_INVALID", "the bound preset owner differs")
        resolver = getattr(service._workspace, "read_saved_strategy_version", None)
        if not callable(resolver):
            refuse("PAPER_STRATEGY_SWITCH_STRATEGY_OWNER_UNAVAILABLE", "saved strategy identity is unavailable")
        try:
            identity = resolver(target_strategy_version)
            preset_projection = paper_application._resolve_preset_configuration(binding)
        except Exception as exc:
            code = getattr(exc, "code", None)
            refuse(
                code if type(code) is str else "PAPER_STRATEGY_SWITCH_BINDING_INVALID",
                "the approved target preset or strategy could not be reloaded",
            )
        target_configuration = (
            preset_projection.get("configuration")
            if isinstance(preset_projection, Mapping) else None
        )
        if (
            not isinstance(identity, Mapping)
            or identity.get("schema_id") != "AQN-STRATEGY-WORKSPACE-SAVED-VERSION/1"
            or identity.get("strategy_version") != target_strategy_version
            or identity.get("strategy_digest") != target_strategy_digest
            or not isinstance(target_configuration, Mapping)
            or target_configuration.get("account_id")
            != self._ledger.snapshot().get("account_id")
            or target_configuration.get("strategy_version") != target_strategy_version
            or _preset_digest_hex(preset_projection.get("configuration_digest"))
            != target_config_digest
        ):
            refuse("PAPER_STRATEGY_SWITCH_IDENTITY_INVALID", "saved strategy or target config changed")

        try:
            scheduler.assert_preset_activation_current(binding)
            self._assert_runtime_active()
            self._assert_emergency_stop_clear()
        except Exception as exc:
            code = getattr(exc, "code", None)
            refuse(
                code if type(code) is str else "PAPER_STRATEGY_SWITCH_BINDING_STALE",
                "the approved Scheduler activation is no longer current",
            )

        ledger_state = self._ledger.snapshot()
        if (
            type(ledger_state.get("version")) is not int
            or ledger_state["version"] < switch["expected_ledger_version"]
        ):
            refuse("PAPER_STRATEGY_SWITCH_LEDGER_ROLLBACK", "the Ledger predates the reviewed switch")
        try:
            current_snapshot = self.inspect_strategy_switch_snapshot()
        except Exception as exc:
            code = getattr(exc, "code", None)
            refuse(
                code if type(code) is str else "PAPER_STRATEGY_SWITCH_STATE_NOT_READY",
                "the current Ledger is not safe to apply the approved switch",
            )

        current_session = self._session_metadata
        if (
            self._strategy_version == target_strategy_version
            and current_session.get("strategy_version") == target_strategy_version
            and current_session.get("configuration_digest") == target_config_digest
        ):
            try:
                verified = self._session_store.verify_context(
                    ledger_state=ledger_state,
                    strategy_version=target_strategy_version,
                    jobs_path=self._coordinator.jobs_path,
                )
            except Exception as exc:
                refuse("PAPER_STRATEGY_SWITCH_SESSION_BINDING_INVALID", "the rebound Session is not current")
            if verified != current_session:
                refuse("PAPER_STRATEGY_SWITCH_SESSION_BINDING_INVALID", "the rebound Session metadata changed")
            return {
                "status": "APPLIED",
                "task_key": task_key,
                "strategy_version": target_strategy_version,
                "strategy_digest": target_strategy_digest,
                "activation_generation": binding["activation_generation"],
                "ledger_version": ledger_state["version"],
                "old_order_disposition": disposition,
                # The original owner may already have persisted the first
                # outcomes. A later replay must not label newer orders as
                # orders reviewed in the old approval.
                "old_order_outcomes": [],
            }
        if (
            self._strategy_version != current_session.get("strategy_version")
            or current_session.get("configuration_digest")
            != getattr(self._session_store, "_configuration_digest", None)
        ):
            refuse("PAPER_STRATEGY_SWITCH_SESSION_BINDING_INVALID", "current Runtime and Session differ")

        if (
            current_snapshot["ledger_version"] < switch["expected_ledger_version"]
            or current_snapshot["old_order_snapshot_digest"]
            != switch["old_order_snapshot_digest"]
        ):
            refuse(
                "PAPER_STRATEGY_SWITCH_OLD_ORDERS_CHANGED",
                "new or replaced orders appeared after the reviewed switch",
            )

        old_order_outcomes = []
        retained_orders = {}
        if disposition == "CANCEL_PENDING_OLD_ORDERS":
            if current_snapshot["old_orders"] and (
                type(cancellation_owner) is not PaperOrderCancellationOwner
                or getattr(cancellation_owner, "_application", None) is not paper_application
                or getattr(cancellation_owner, "_profile_lease", None) is not lease
                or getattr(cancellation_owner, "_resources", None)
                is not getattr(paper_application, "_runtime_qualification_resources", None)
            ):
                refuse(
                    "PAPER_STRATEGY_SWITCH_CANCELLATION_OWNER_UNAVAILABLE",
                    "the original cancellation owner is unavailable",
                )
            generation = binding["activation_generation"]
            for item in current_snapshot["old_orders"]:
                order_id = item["order_id"]
                latest_order = self._ledger.snapshot().get("orders", {}).get(order_id)
                if type(latest_order) is not dict or latest_order.get("state") in TERMINAL:
                    old_order_outcomes.append({
                        "order_id": order_id, "status": "TERMINAL", "reason": None,
                    })
                    continue
                order_digest = hashlib.sha256(order_id.encode("utf-8")).hexdigest()[:32]
                cancellation_key = f"strategy-switch-{generation}-{order_digest}"
                try:
                    self._assert_emergency_stop_clear()
                    self.cancel_order(
                        command_key=cancellation_key,
                        order_id=order_id,
                        cancellation_owner=cancellation_owner,
                    )
                    old_order_outcomes.append({
                        "order_id": order_id, "status": "CANCELLED", "reason": None,
                    })
                except Exception as exc:
                    after = self._ledger.snapshot().get("orders", {}).get(order_id)
                    if type(after) is dict and after.get("state") in TERMINAL:
                        old_order_outcomes.append({
                            "order_id": order_id, "status": "TERMINAL", "reason": None,
                        })
                        continue
                    retained_reason = _switch_retained_order_reason(exc, latest_order, after)
                    if retained_reason is not None:
                        retained_orders[order_id] = latest_order["terms"]
                        old_order_outcomes.append({
                            "order_id": order_id, "status": "RETAINED", "reason": retained_reason,
                        })
                        continue
                    code = getattr(exc, "code", None)
                    refuse(
                        code if type(code) is str else "PAPER_STRATEGY_SWITCH_CANCEL_FAILED",
                        "an approved old-order remainder could not be cancelled",
                    )
            after_cancel = self._ledger.snapshot()
            if any(
                type(order) is not dict
                or (order.get("state") not in TERMINAL
                    and (order_id not in retained_orders
                         or order.get("terms") != retained_orders[order_id]))
                for order_id, order in after_cancel.get("orders", {}).items()
            ):
                refuse(
                    "PAPER_STRATEGY_SWITCH_OLD_ORDERS_REMAIN",
                    "approved old-order cancellations did not reach terminal state",
                )
        else:
            old_order_outcomes = [
                {"order_id": item["order_id"], "status": "RETAINED",
                 "reason": "KEEP_OLD_ORDERS_APPROVED"}
                for item in current_snapshot["old_orders"]
            ]

        final_snapshot = self.inspect_strategy_switch_snapshot()
        if final_snapshot["old_order_snapshot_digest"] != switch["old_order_snapshot_digest"]:
            refuse(
                "PAPER_STRATEGY_SWITCH_OLD_ORDERS_CHANGED",
                "the old-order population changed while applying the switch",
            )

        try:
            current_session = self._session_store.verify_context(
                ledger_state=self._ledger.snapshot(),
                strategy_version=self._strategy_version,
                jobs_path=self._coordinator.jobs_path,
            )
            if current_session != self._session_metadata:
                raise PaperSessionError("PAPER_SESSION_BINDING_CHANGED")
            activation_key_hash = hashlib.sha256(
                binding["activation_command_key"].encode("utf-8")
            ).hexdigest()[:24]
            archive_path = self._profile_dir / (
                f"{PaperSessionStore.FILE_NAME}.strategy-switch-{activation_key_hash}-"
                f"{binding['activation_generation']}.archive"
            )
            if archive_path.exists():
                raise PaperSessionError("PAPER_SESSION_ARCHIVE_CONFLICT")
            coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
            rebound_state = self._ledger.snapshot()
            new_store = PaperSessionStore.create(
                self._profile_dir,
                profile_lease=lease,
                ledger_state=rebound_state,
                strategy_version=target_strategy_version,
                configuration_digest=target_config_digest,
                jobs_path=coordinator.jobs_path,
                rebind=True,
                archive_path=archive_path,
            )
            new_store.bind_runtime_state(rebound_state, coordinator.jobs_path)
            new_metadata = new_store.verify_context(
                ledger_state=rebound_state,
                strategy_version=target_strategy_version,
                jobs_path=coordinator.jobs_path,
            )
            if new_metadata.get("configuration_digest") != target_config_digest:
                raise PaperSessionError("PAPER_SESSION_CONFIGURATION_DIGEST_INVALID")
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            refuse(
                code if type(code) is str else "PAPER_STRATEGY_SWITCH_SESSION_REBIND_FAILED",
                "the existing Session could not be archived and rebound",
            )

        # The old Session remains in the deterministic archive. Replace only
        # in-memory handles after the new owner has verified the exact Ledger.
        self._session_store = new_store
        self._session_metadata_owner = (
            new_store, lease, new_store.profile_dir, new_store._configuration_digest,
        )
        self._session_metadata = dict(new_metadata)
        self._anchored_ledger_version = rebound_state["version"]
        self._anchored_ledger_state_hash = _anchor_digest(rebound_state)
        self._coordinator = _LeaseFencedCoordinator(coordinator, new_store)
        self._strategy_version = target_strategy_version
        return {
            "status": "APPLIED",
            "task_key": task_key,
            "strategy_version": target_strategy_version,
            "strategy_digest": target_strategy_digest,
            "activation_generation": binding["activation_generation"],
            "ledger_version": rebound_state["version"],
            "old_order_disposition": disposition,
            "old_order_outcomes": old_order_outcomes,
        }

    @contextmanager
    def _automatic_phase_acceptance_scope(
        self, result, intent, binding, *, target_date, policy_id,
        calendar_id, expected_version,
    ):
        """Keep the already verified original chain local to one submit call.

        This scope conveys no model, source or order authority. Legacy and
        continuous paths do not consume it; HOLD/NO_ORDER and old receipt
        reconciliation keep their existing behavior.
        """
        holder = self._automatic_phase_intent_inputs
        if getattr(holder, "value", None) is not None:
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_INVALID")
        coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
        policy = self._ledger.policies.get(policy_id)
        calendar = self._ledger.calendars.get(calendar_id)
        policy_digest = _fingerprint(policy.manifest()) if policy is not None else None
        key = "intent-" + hashlib.sha256(
            (intent.task_id + ":" + intent.instrument_id).encode("utf-8")
        ).hexdigest()
        scope = _AutomaticPhaseIntentScope(
            self, coordinator, self._ledger, self._snapshot_store, self.profile_lease,
            self._ledger.clock, getattr(coordinator, "risk_gate", None), result, intent, binding,
            _fingerprint(binding), _research_result_fingerprint(result),
            policy, policy_digest, calendar, target_date, policy_id, calendar_id,
            self._ledger.snapshot()["account_id"], expected_version, key, "",
        )
        from dataclasses import replace
        scope = replace(scope, material_digest=_fingerprint(_automatic_phase_intent_material(scope)))
        holder.value = holder.issued = scope
        try:
            yield
        finally:
            holder.__dict__.clear()

    def _select_daily_automatic_exit_binding(
        self, *, result, instrument_id, target_date, policy_id, calendar_id,
        expected_binding=None,
    ):
        """Reprove one current /11 route for an excluded positive holding."""
        holder = getattr(self._daily_research_execution, "value", None)
        if (type(holder) is not _DailyResearchScopeHolder
                or holder.daily_scope_task is None):
            if expected_binding is not None:
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
            return None

        from aq_next.daily_scope_task import DailyScopeTaskContext
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_scheduler import PaperScheduler, ScheduledPaperResearch
        from aq_next.execution.paper_default_policy import PaperDefaultPolicy, instrument_key
        from aq_next.daily_scope_exit_selection import resolve_registered_daily_held_exit_bindings
        from aq_next.execution.coordinator import manual_daily_scope_execution_policy
        from aq_next.daily_scope_automatic_exit import select_daily_scope_automatic_exit_binding

        validator = getattr(self, "_daily_scope_task_validator", None)
        application = getattr(validator, "__self__", None)
        scheduler = getattr(application, "_scheduler", None)
        root_spec = self._daily_research_spec
        task = holder.daily_scope_task
        context = holder.selected_context
        if (type(application) is not PaperApplication
                or getattr(validator, "__func__", None)
                    is not PaperApplication._resolve_daily_scope_task_context
                or application._runtime is not self
                or type(scheduler) is not PaperScheduler
                or scheduler is not self._emergency_control_owner
                or type(task) is not ScheduledPaperResearch
                or type(context) is not DailyScopeTaskContext
                or root_spec is None or application._spec is not root_spec
                or root_spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
                or task.task_key != holder.task_id
                or result.task.task_id != holder.task_id
                or context.task_key != task.task_key
                or holder.policy.policy_id != policy_id
                or type(holder.policy) is not PaperDefaultPolicy
                or context.scope.calendar_id != calendar_id
                or target_date not in context.scope.trading_days):
            raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_NOT_READY")

        business_symbols = tuple(context.scope.symbols)
        try:
            if instrument_key(instrument_id) in {
                instrument_key(symbol) for symbol in business_symbols
            }:
                if expected_binding is not None:
                    raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
                return None
            reading = self._ledger.clock()
            selected = resolve_registered_daily_held_exit_bindings(
                ledger=self._ledger, scheduler=scheduler,
                snapshot_store=self._snapshot_store, root_spec=root_spec,
                reading=reading, current_risk_policy=holder.policy,
            )
            if (selected.current_risk_policy is not holder.policy
                    or selected.held_context.account_context.scope.scope_id
                        != context.scope.scope_id
                    or selected.held_context.account_context.scope.calendar_id != calendar_id):
                raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_CHANGED")
            binding = select_daily_scope_automatic_exit_binding(
                selected, instrument_id=instrument_id,
                business_symbols=business_symbols, expected_binding=expected_binding,
            )
            if binding is None:
                return None
            policy = manual_daily_scope_execution_policy(
                self._ledger, selected.held_context.account_context,
                policy_id=binding.policy.policy_id, calendar_id=calendar_id,
                held_exit_binding=binding,
                current_risk_policy=holder.policy,
            )
            registered_policy = self._ledger.policies.get(binding.policy.policy_id)
            if (registered_policy is not policy
                    or canonical(policy.manifest()) != canonical(binding.policy.manifest())
                    or target_date not in binding.trading_days):
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
            self._manual_daily_scope_exit_session_receipt_current(binding)
            return binding
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str
                else "DAILY_HELD_EXIT_VERSION_SELECTION_NOT_READY",
            ) from exc

    def _automatic_phase_intent_binding(
        self, *, risk_owner, terms, command_key, account_id,
        expected_ledger_version, round_key,
    ) -> str:
        """Read the original full chain inside the admitted Risk scope.

        The original Ledger invokes this again at its final CAS through the
        same Risk owner. Caller digests and serialized DTOs are not inputs.
        """
        holder = getattr(self, "_automatic_phase_intent_inputs", None)
        scope = getattr(holder, "value", None)
        if type(self) is not ApplicationRuntime or type(scope) is not _AutomaticPhaseIntentScope:
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_NOT_READY")
        try:
            coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
            result, intent, binding = scope.result, scope.intent, scope.snapshot_binding
            policy = self._ledger.policies.get(scope.policy_id)
            validator = getattr(self._ledger, "risk_admission_validator", None)
            if (
                scope is not getattr(holder, "issued", None)
                or scope.runtime is not self or scope.coordinator is not coordinator
                or scope.ledger is not self._ledger or scope.snapshot_store is not self._snapshot_store
                or scope.profile_lease is not self.profile_lease
                or scope.clock_owner is not self._ledger.clock
                or coordinator.ledger is not self._ledger
                or coordinator.profile_lease is not self.profile_lease
                or scope.risk_owner is not risk_owner or coordinator.risk_gate is not risk_owner
                or getattr(validator, "__self__", None) is not risk_owner
                or type(result) is not RuntimeResearchResult
                or type(result.task) is not ResearchTask or type(intent) is not ResearchIntent
                or result.intent_for(intent.instrument_id) is not intent
                or getattr(result.task, "decision_schema_version", 1) != 2
                or getattr(intent, "decision_schema_version", 1) != 2
                or result.mode != "PAPER" or result.acceptable_for_paper is not True
                or result.task.strategy_version != self._strategy_version
                or intent.task_id != result.task.task_id
                or intent.snapshot_id != result.task.snapshot_id
                or intent.strategy_version != result.task.strategy_version
                or intent.expires_at != result.task.expires_at
                or intent.data_origin != result.provenance.data_origin
                or result.task.snapshot_id != result.provenance.snapshot_ref
                or binding.get("snapshot_ref") != result.provenance.snapshot_ref
                or binding.get("snapshot_content_hash") != result.provenance.snapshot_content_hash
                or binding.get("snapshot_origin") != result.provenance.data_origin
                or result.result_id != _fingerprint(_research_result_unsigned(result))
                or self._issued_results.get(result.result_id) != scope.result_fingerprint
                or _research_result_fingerprint(result) != scope.result_fingerprint
                or self._result_snapshot_bindings.get(result.result_id) is not binding
                or _fingerprint(binding) != scope.snapshot_fingerprint
                or self._result_expected_versions.get(result.result_id) != scope.expected_version
                or policy is None or policy is not scope.policy
                or _fingerprint(policy.manifest()) != scope.policy_digest
                or self._ledger.calendars.get(scope.calendar_id) is not scope.calendar
                or scope.calendar is None or scope.target_date not in scope.calendar
                or scope.account_id != account_id
                or self._ledger.snapshot()["account_id"] != account_id
                or scope.expected_version != expected_ledger_version
                or scope.command_key != command_key or round_key != result.task.task_id
                or type(terms) is not dict
                or canonical_instrument_identity(terms.get("instrument_id"))
                != canonical_instrument_identity(intent.instrument_id)
                or terms.get("strategy_id") != intent.strategy_version
                or terms.get("side") != {"BUY": "BUY", "ADD": "BUY", "REDUCE": "SELL", "EXIT": "SELL"}.get(intent.action)
                or terms.get("target_date") != scope.target_date
                or terms.get("policy_id") != scope.policy_id
                or terms.get("calendar_id") != scope.calendar_id
                or _instant(terms.get("decision_at"), "decision_at")
                != _instant(result.research_completed_at, "research_completed_at")
                or _instant(terms.get("knowledge_cutoff"), "knowledge_cutoff")
                != _instant(binding.get("snapshot_cutoff"), "snapshot_cutoff")
                or _fingerprint(_automatic_phase_intent_material(scope)) != scope.material_digest
            ):
                raise ValueError("original automatic intent chain changed")
            if terms.get("phase_order_contract_id") == PAPER_PHASE_ORDER_CONTRACT_ID:
                # /9 execution expires at its fixed phase endpoint. The actual
                # new-intent TTL is checked independently on the original clock.
                source = phase_continuous_source_capability(policy.manifest())
                phase_id = terms.get("phase_id")
                endpoint_time = {
                    "OPEN_AUCTION": time(9, 25), "CLOSE_AUCTION": time(15, 0),
                    "FIXED_PRICE_MATCH": time(15, 30),
                }.get(phase_id)
                if source is None or endpoint_time is None:
                    raise ValueError("automatic phase manifest unavailable")
                row = _phase_manifest_row(source, phase_id)
                endpoint = datetime.combine(date.fromisoformat(scope.target_date), endpoint_time, SHANGHAI)
                if (
                    terms.get("phase_evidence_contract_id") != PAPER_PHASE_EVIDENCE_CONTRACT_ID
                    or terms.get("phase_manifest_digest") != source["phase_manifest_digest"]
                    or row.get("order_kind") != ("CLOSING_PRICE" if phase_id == "FIXED_PRICE_MATCH" else "LIMIT")
                    or _instant(terms.get("expires_at"), "expires_at") != endpoint
                ):
                    raise ValueError("automatic phase endpoint changed")
            elif _instant(terms.get("expires_at"), "expires_at") > _instant(intent.expires_at, "intent.expires_at"):
                raise ValueError("continuous execution exceeds original intent TTL")
            self.profile_lease.assert_owner()
            self._verify_snapshot_binding(binding)
            reading = scope.clock_owner()
            if (
                type(reading) is not ClockReading
                or reading.lower > reading.upper
                or _instant(result.research_completed_at, "research_completed_at") > reading.lower
                or reading.upper >= _instant(intent.expires_at, "intent.expires_at")
            ):
                raise ValueError("original automatic intent TTL expired")
        except Exception:
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_INVALID") from None
        return scope.material_digest

    def _assert_automatic_phase_plan_at_clock(self, *, risk_owner, admission, terms, reading):
        """Use the last original Ledger reading without another callback."""
        holder = self._automatic_phase_intent_inputs
        scope = getattr(holder, "value", None)
        if type(scope) is not _AutomaticPhaseIntentScope:
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_NOT_READY")
        coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
        if (scope is not getattr(holder, "issued", None)
                or scope.runtime is not self or scope.coordinator is not coordinator
                or scope.ledger is not self._ledger
                or scope.profile_lease is not self.profile_lease
                or scope.clock_owner is not self._ledger.clock
                or scope.risk_owner is not risk_owner or coordinator.risk_gate is not risk_owner
                or admission.account_id != scope.account_id
                or admission.ledger_version != scope.expected_version
                or admission.round_key != scope.result.task.task_id
                or admission.trading_day != scope.target_date):
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_INVALID")
        coordinator._assert_automatic_weight_plan_current(
            risk_owner=risk_owner, terms=terms, command_key=scope.command_key,
            expected_version=scope.expected_version, reading=reading,
        )

    def _fresh_daily_research_batch_guard(self, result, intent):
        """Require the live batch for a fresh order from a scoped daily task."""
        spec = getattr(self, "_daily_research_spec", None)
        if getattr(spec, "account_configuration_schema", None) != "AQN-PAPER-ACCOUNT-CONFIG/7":
            return None
        holder = getattr(self._daily_research_execution, "value", None)
        if type(holder) is _DailyResearchScopeHolder and holder.daily_scope_task is not None:
            from aq_next.daily_scope_source import DailyScopeSourceViewError, daily_scope_research_intent_guard

            try:
                return daily_scope_research_intent_guard(
                    self, task=holder.daily_scope_task, result=result, intent=intent,
                )
            except DailyScopeSourceViewError as exc:
                raise LedgerError(exc.code) from None

        # A restored handle lacks the process-local holder. Consult the exact
        # original Scheduler record, not the task-name syntax or a display
        # projection. Never reconstruct opening eligibility from that record.
        from aq_next.paper_scheduler import PaperScheduler

        scheduler = self._emergency_control_owner
        lease = self.profile_lease
        if type(scheduler) is not PaperScheduler or scheduler._profile_lease is not lease:
            raise LedgerError("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
        if lease.holds_scope():
            with lease.operation(), lease.sqlite_connection_scope():
                tasks = scheduler._read_verified_scoped()["tasks"]
        else:
            tasks = scheduler._read_verified()["tasks"]
        original = tasks.get(result.task.task_id)
        if original is not None and original.get("daily_scope_binding_json") is not None:
            raise LedgerError("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
        return None

    @_paper_operation
    def accept_intent(
        self,
        result: RuntimeResearchResult,
        *,
        instrument_id: str,
        target_date: str,
        policy_id: str,
        calendar_id: str,
        automatic_permit=None,
    ) -> dict:
        if type(result) is not RuntimeResearchResult:
            raise ApplicationRuntimeError("RESEARCH_RESULT_INVALID", "an issued Paper research result is required")
        final_key = "acceptance:" + result.result_id + ":" + instrument_id
        prepared_key = "acceptance-prepared:" + result.result_id + ":" + instrument_id
        self._assert_runtime_active(repair_key=(final_key, prepared_key))
        expected_result = self._issued_results.get(result.result_id)
        unsigned = _research_result_unsigned(result)
        if (
            expected_result is None
            or result.result_id != _fingerprint(unsigned)
            or expected_result != _research_result_fingerprint(result)
        ):
            raise ApplicationRuntimeError("UNTRUSTED_RESEARCH_RESULT", "result was not issued by this runtime")
        activation_binding = None
        activation_guard = None
        if result.preset_activation_binding is not None:
            activation_binding = _validate_preset_activation_binding(
                result.preset_activation_binding, task_key=result.task.task_id,
            )
            validator = getattr(self, "_preset_activation_validator", None)
            if not callable(validator):
                raise ApplicationRuntimeError(
                    "PAPER_PRESET_ACTIVATION_OWNER_UNAVAILABLE",
                    "the original Scheduler owner cannot validate this result",
                )

            def activation_guard():
                try:
                    validator(activation_binding)
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    raise ApplicationRuntimeError(
                        code if isinstance(code, str) else "PAPER_PRESET_ACTIVATION_STALE",
                        "the Scheduler activation is no longer current",
                    ) from exc

            activation_guard()
        if result.mode != "PAPER" or result.task.strategy_version != self._strategy_version:
            raise ApplicationRuntimeError("RESEARCH_BINDING_MISMATCH", "result mode or strategy does not match runtime")
        if result.provenance.data_origin not in {
            SourceOrigin.SYNTHETIC.value,
            SourceOrigin.OBSERVED_FREE.value,
        }:
            raise ApplicationRuntimeError(
                "IMPORTED_UNVERIFIED_RESEARCH_ONLY", "imported-unverified research cannot create a Paper order"
            )
        if not result.acceptable_for_paper:
            raise ApplicationRuntimeError(
                "LEDGER_CHANGED_DURING_RESEARCH", "ledger changed while research was running; result must be reevaluated"
            )
        try:
            self._verify_snapshot_binding(self._result_snapshot_bindings[result.result_id])
        except Exception as exc:
            raise ApplicationRuntimeError(
                "SNAPSHOT_STORAGE_INVALID", "bound research snapshot is no longer available"
            ) from exc
        self._validate_research_execution_target(
            result, target_date=target_date, policy_id=policy_id, calendar_id=calendar_id,
        )
        daily_scope_holder = getattr(self._daily_research_execution, "value", None)
        daily_scope_guard = None
        if (type(daily_scope_holder) is _DailyResearchScopeHolder
                and daily_scope_holder.daily_scope_task is not None):
            if result.task.task_id != daily_scope_holder.task_id:
                raise ApplicationRuntimeError(
                    "DAILY_RESEARCH_BINDING_INVALID",
                    "the research result does not belong to the selected scheduled task",
                )

            def daily_scope_guard(*, revalidate_sources):
                self._assert_daily_research_scope_current(
                    daily_scope_holder, target_date=target_date,
                    policy_id=policy_id, calendar_id=calendar_id,
                    revalidate_sources=revalidate_sources,
                )

            daily_scope_guard(revalidate_sources=True)
        intent = result.intent_for(instrument_id)
        personal_execution = self._current_personal_task_execution()
        personal_execution_guard = None
        if personal_execution is not None:
            def personal_execution_guard():
                self._revalidate_personal_task_execution(
                    personal_execution, task_id=result.task.task_id, intent=intent,
                )
            personal_execution_guard()
        acceptance_request_payload = {
            "result_id": result.result_id, "instrument_id": instrument_id, "target_date": target_date,
            "policy_id": policy_id, "calendar_id": calendar_id,
        }
        if activation_binding is not None:
            acceptance_request_payload["preset_activation_binding"] = activation_binding
        acceptance_request = _fingerprint(acceptance_request_payload)
        intent_key = (result.result_id, instrument_id)
        replay = self._accepted_intents.get(intent_key)
        accepted = None
        daily_batch_guard = None
        daily_batch_checked = False

        def assert_fresh_batch():
            nonlocal daily_batch_guard, daily_batch_checked
            if not daily_batch_checked:
                daily_batch_guard = self._fresh_daily_research_batch_guard(result, intent)
                daily_batch_checked = True
            if daily_batch_guard is not None:
                daily_batch_guard()

        def reconcile(cause):
            try:
                if activation_guard is not None:
                    activation_guard()
                binding = self._result_snapshot_bindings[result.result_id]
                causality = _research_causality_kwargs(result, binding)
                preset_binding = (
                    {"preset_activation_binding": activation_binding}
                    if activation_binding is not None else {}
                )
                return self._coordinator.reconcile_intent(
                    intent, target_date=target_date, policy_id=policy_id, calendar_id=calendar_id,
                    expected_version=expected_version,
                    require_durable_order_receipt=replay is None,
                    **causality, **preset_binding,
                )
            except LedgerError as reconciliation:
                if str(reconciliation) in {"INTENT_RECEIPT_NOT_FOUND", "VERSION_CONFLICT"}:
                    # A fresh submit can be rejected by a deterministic ledger
                    # rule before anything is committed.  If exact-receipt
                    # reconciliation confirms there is no command, keep that
                    # stable business code visible to the caller.  Only
                    # non-ledger/uncertain failures need the generic
                    # ACCEPTANCE_NOT_COMMITTED envelope.
                    if isinstance(cause, LedgerError):
                        raise cause
                    raise ApplicationRuntimeError(
                        "ACCEPTANCE_NOT_COMMITTED", "no durable receipt exists for the exact acceptance command"
                    ) from cause
                raise ApplicationRuntimeError(
                    "ACCEPTANCE_RESULT_UNKNOWN", "the exact acceptance receipt could not be verified"
                ) from cause
            except Exception as reconciliation:
                reconciliation_code = getattr(reconciliation, "code", None)
                if (activation_guard is not None
                        and isinstance(reconciliation_code, str)
                        and reconciliation_code.startswith(("PAPER_PRESET_", "PRESET_ACTIVATION_"))):
                    raise
                raise ApplicationRuntimeError(
                    "ACCEPTANCE_RESULT_UNKNOWN", "the exact acceptance receipt could not be verified"
                ) from reconciliation

        if replay is not None:
            if replay[0] != acceptance_request:
                raise ApplicationRuntimeError(
                    "ACCEPTANCE_REPLAY_CONFLICT", "an accepted intent cannot be replayed with changed bindings"
                )
            expected_version = replay[1]
            if getattr(intent, "decision_schema_version", 1) == 2:
                # A v2 replay resolves the exact jobs/ledger plan first.  A
                # durable receipt (including a durable NO_ORDER plan) does not
                # need a new scheduler permit or trusted-clock sample.
                accepted = reconcile(None)
            elif result.research_completed_at is None:
                # Historical results have no observed completion timestamp.
                # Even an existing receipt is reconciled without resubmission.
                accepted = reconcile(None)
        else:
            prepared = self._prepared_acceptances.get(intent_key)
            if prepared is not None:
                if prepared[0] != acceptance_request:
                    raise ApplicationRuntimeError(
                        "ACCEPTANCE_REPLAY_CONFLICT", "prepared intent cannot be replayed with changed bindings"
                    )
                expected_version = prepared[1]
            else:
                if result.research_completed_at is None:
                    raise ApplicationRuntimeError(
                        "RESEARCH_COMPLETION_TIME_UNVERIFIED",
                        "legacy research without a completion time cannot create a new acceptance",
                    )
                expected_version = self._result_expected_versions[result.result_id]
                assert_fresh_batch()
                if self._session_store is not None:
                    try:
                        prepared_hash = self._session_store.record_acceptance_prepared(
                            result=result, instrument_id=instrument_id, target_date=target_date,
                            policy_id=policy_id, calendar_id=calendar_id,
                            acceptance_request=acceptance_request, expected_version=expected_version,
                        )
                    except Exception as exc:
                        raise ApplicationRuntimeError(
                            "ACCEPTANCE_NOT_PREPARED", "acceptance was not submitted because preparation is not durable"
                        ) from exc
                    self._prepared_acceptances[intent_key] = (
                        acceptance_request, expected_version, prepared_hash,
                    )
            if result.research_completed_at is None:
                accepted = reconcile(None)
            elif expected_version != self._ledger.snapshot()["version"]:
                accepted = reconcile(None)
        automatic_commit_context_factory = None
        automatic_plan_guard = None
        execution_policy_id = policy_id
        daily_exit_binding = None
        daily_exit_guard = None
        if accepted is None:
            assert_fresh_batch()
        if accepted is None and daily_scope_guard is not None:
            daily_exit_binding = self._select_daily_automatic_exit_binding(
                result=result, instrument_id=instrument_id, target_date=target_date,
                policy_id=policy_id, calendar_id=calendar_id,
            )
            if daily_exit_binding is not None:
                execution_policy_id = daily_exit_binding.policy.policy_id

                def daily_exit_guard():
                    current = self._select_daily_automatic_exit_binding(
                        result=result, instrument_id=instrument_id,
                        target_date=target_date, policy_id=policy_id,
                        calendar_id=calendar_id,
                        expected_binding=daily_exit_binding,
                    )
                    if current != daily_exit_binding:
                        raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_CHANGED")

        bound_gate = getattr(self, "_automatic_permit_gate", None)
        if accepted is None and getattr(intent, "decision_schema_version", 1) == 2:
            if bound_gate is not None:
                if automatic_permit is None:
                    raise ApplicationRuntimeError(
                        "AUTO_RESEARCH_SUPERSEDED", "new v2 acceptance requires the current scheduler permit"
                    )
                try:
                    gate, permit = automatic_permit
                    if gate is not bound_gate or self._automatic_result_permits.get(
                        result.result_id
                    ) is not permit.run_id:
                        raise LedgerError("AUTO_RESEARCH_SUPERSEDED")
                    gate.assert_permit(permit)
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    raise ApplicationRuntimeError(
                        code if isinstance(code, str) else "AUTO_RESEARCH_SUPERSEDED",
                        "automatic research permit is no longer current",
                    ) from exc

                def automatic_plan_guard():
                    if personal_execution_guard is not None:
                        personal_execution_guard()
                    if daily_scope_guard is not None:
                        daily_scope_guard(revalidate_sources=False)
                    if daily_exit_guard is not None:
                        daily_exit_guard()
                    if daily_batch_guard is not None:
                        daily_batch_guard()
                    gate.assert_permit(permit)

                def automatic_commit_context_factory(plan, *, rollback=None):
                    checks = (
                        (lambda: daily_batch_guard(terms=plan["terms"]),)
                        if daily_batch_guard is not None else ()
                    )
                    return gate.commit_context(
                        permit,
                        valid_until=plan.get("valid_until"),
                        ledger=self._ledger,
                        rollback=rollback,
                        **({"checks": checks} if checks else {}),
                    )
        if accepted is None:
            try:
                submit_kwargs = {
                    "target_date": target_date, "policy_id": execution_policy_id,
                    "calendar_id": calendar_id, "expected_version": expected_version,
                    **_research_causality_kwargs(
                        result, self._result_snapshot_bindings[result.result_id]
                    ),
                }
                replay_binding = getattr(self, "_daily_replay_market_time", None)
                if replay_binding is not None:
                    snap_binding = self._result_snapshot_bindings[result.result_id]
                    if snap_binding.get("snapshot_cutoff") != replay_binding["knowledge_cutoff"]:
                        raise ApplicationRuntimeError(
                            "DAILY_REPLAY_MARKET_TIME_MISMATCH",
                            "historical replay cannot reuse a different snapshot cutoff",
                        )
                    submit_kwargs["knowledge_cutoff"] = replay_binding["knowledge_cutoff"]
                    submit_kwargs["decision_at"] = replay_binding["decision_at"]
                    submit_kwargs["replay_clock_contract_id"] = replay_binding["contract_id"]
                    submit_kwargs["wall_valid_until"] = replay_binding["wall_valid_until"]
                if daily_exit_binding is not None:
                    submit_kwargs["approved_policy_id"] = policy_id
                    submit_kwargs["daily_exit_binding_id"] = daily_exit_binding.binding_id
                if activation_binding is not None:
                    submit_kwargs["preset_activation_binding"] = activation_binding
                if automatic_commit_context_factory is not None and getattr(
                    intent, "decision_schema_version", 1
                ) == 2:
                    submit_kwargs["commit_context_factory"] = automatic_commit_context_factory
                    submit_kwargs["automatic_plan_guard"] = automatic_plan_guard
                if (isinstance(self._coordinator, _LeaseFencedCoordinator)
                        or activation_guard is not None or daily_scope_guard is not None
                        or personal_execution_guard is not None or daily_batch_guard is not None):
                    def final_acceptance_guard():
                        if isinstance(self._coordinator, _LeaseFencedCoordinator):
                            self._verify_snapshot_binding(
                                self._result_snapshot_bindings[result.result_id]
                            )
                        if activation_guard is not None:
                            activation_guard()
                        if daily_scope_guard is not None:
                            daily_scope_guard(revalidate_sources=True)
                        if daily_exit_guard is not None:
                            daily_exit_guard()
                        if personal_execution_guard is not None:
                            personal_execution_guard()
                        if daily_batch_guard is not None:
                            daily_batch_guard()

                    submit_kwargs["precommit_guard"] = final_acceptance_guard
                with (self._automatic_phase_acceptance_scope(
                    result, intent, self._result_snapshot_bindings[result.result_id],
                    target_date=target_date, policy_id=execution_policy_id,
                    calendar_id=calendar_id,
                    expected_version=expected_version,
                ) if getattr(intent, "decision_schema_version", 1) == 2 else nullcontext()):
                    accepted = self._coordinator.submit_intent(intent, **submit_kwargs)
            except Exception as original:
                # A permit can be invalidated while a v2 plan is being
                # produced.  In particular, the coordinator may already have
                # saved a NO_ORDER plan before its post-plan guard notices an
                # intervention.  That plan is not a durable acceptance and
                # must not be reconciled into a successful NO_ORDER result.
                # Durable accepts remain recoverable through the normal
                # reconciliation path below for every other failure.
                original_code = getattr(original, "code", None)
                if (original_code == "AUTO_RESEARCH_SUPERSEDED"
                        or (activation_guard is not None
                            and isinstance(original_code, str)
                            and original_code.startswith(("PAPER_PRESET_", "PRESET_ACTIVATION_")))):
                    raise
                # A durable ledger accept may succeed even if its receipt is
                # lost between the coordinator and this runtime.
                accepted = reconcile(original)
        if replay is None:
            # Advance only to the version produced by this exact command.  A
            # later global snapshot could include pause/resume or another writer
            # and must never be attributed to this research result.
            raw_receipt, sizing = _split_acceptance_receipt(accepted, intent)
            command_version = raw_receipt.get("version")
            if command_version is not None:
                if type(command_version) is not int or command_version != expected_version + 1:
                    raise ApplicationRuntimeError(
                        "ACCEPTANCE_VERSION_INVALID", "accepted command returned an unexpected ledger version"
                    )
            ledger_state = None
            if self._session_store is not None:
                try:
                    if command_version is not None:
                        ledger_state = self._ledger.snapshot()
                        if ledger_state["version"] != command_version:
                            if (
                                ledger_state["version"] < command_version
                                or not _anchor_matches(ledger_state, self._anchored_ledger_version, self._anchored_ledger_state_hash)
                            ):
                                raise ApplicationRuntimeError(
                                    "ACCEPTANCE_RESULT_UNKNOWN", "ledger advanced before acceptance could be anchored"
                                )
                            ledger_state = None
                    self._session_store.record_acceptance(
                        result=result, instrument_id=instrument_id, target_date=target_date,
                        policy_id=policy_id, calendar_id=calendar_id,
                        acceptance_request=acceptance_request, expected_version=expected_version,
                        command_version=command_version, receipt=raw_receipt,
                        ledger_state=ledger_state, sizing=sizing,
                    )
                    self._session_store.clear_provisional_ledger_anchor()
                except Exception as exc:
                    raise ApplicationRuntimeError(
                        "ACCEPTANCE_RESULT_UNKNOWN", "acceptance may be durable but its session handle was not persisted"
                    ) from exc
            if command_version is not None:
                self._result_expected_versions[result.result_id] = command_version
                if ledger_state is not None:
                    self._anchored_ledger_version = ledger_state["version"]
                    self._anchored_ledger_state_hash = _anchor_digest(ledger_state)
            self._accepted_intents[intent_key] = (acceptance_request, expected_version)
        return accepted

    @_paper_operation
    def confirm(self, command_key: str, order_id: str, event_evidence: dict) -> dict:
        if self._ledger.requires_phase_resolution(order_id):
            raise ApplicationRuntimeError(
                "PHASE_RESOLUTION_REQUIRED",
                "/8 orders require their typed phase evidence resolution",
            )
        self._assert_runtime_active(repair_key="confirmation:" + command_key)
        local_daily_status = False
        if event_evidence.get("origin") == SourceOrigin.OBSERVED_FREE.value:
            if event_evidence.get("execution_mode") != "PAPER_SIMULATION":
                from aq_next.execution.daily_open_evidence import _is_local_daily_status_evidence
                from aq_next.paper_session import PaperSessionStore

                # Pin the exact primitive packet before it reaches the original
                # request hash, Coordinator, or Session. No market facts or
                # loose mapping/subclass may use this no-execution-mode route.
                evidence = dict(event_evidence) if type(event_evidence) is dict else None
                fence = self._coordinator
                if (not _is_local_daily_status_evidence(evidence)
                        or type(self._ledger) is not PaperLedgerStore
                        or type(self._session_store) is not PaperSessionStore
                        or type(fence) is not _LeaseFencedCoordinator
                        or type(fence._coordinator) is not PaperCoordinator
                        or fence.ledger is not self._ledger or fence._coordinator.ledger is not self._ledger
                        or fence._session_store is not self._session_store):
                    raise ApplicationRuntimeError(
                        "PAPER_SIMULATION_MODE_REQUIRED",
                        "observed free quotes may only confirm an explicitly labelled Paper simulation",
                    )
                event_evidence = evidence
                local_daily_status = True
        elif event_evidence.get("origin") != SourceOrigin.SYNTHETIC.value:
            raise ApplicationRuntimeError(
                "SYNTHETIC_EVENT_REQUIRED",
                "event evidence must be synthetic in controlled runs or Paper-simulation observed data",
            )
        request_hash = _fingerprint({"order_id": order_id, "event_evidence": event_evidence})
        replay = self._confirmed_commands.get(command_key)
        if replay is not None:
            if replay[0] != request_hash:
                raise ApplicationRuntimeError(
                    "CONFIRMATION_REPLAY_CONFLICT", "confirmation key cannot be replayed with changed input"
                )
            return replay[1]
        receipt = self._coordinator.confirm(
            command_key, order_id, event_evidence,
            **({"_require_local_daily_status": True} if local_daily_status else {}),
        )
        ledger_state = self._ledger.snapshot()
        if type(receipt.get("version")) is not int or ledger_state["version"] != receipt["version"]:
            raise ApplicationRuntimeError(
                "CONFIRM_RESULT_UNKNOWN", "ledger advanced before confirmation could be anchored"
            )
        if self._session_store is not None:
            try:
                self._session_store.record_confirmation(
                    command_key=command_key, order_id=order_id, event_evidence=event_evidence,
                    receipt=receipt, ledger_state=ledger_state,
                )
                self._session_store.clear_provisional_ledger_anchor()
                self._confirmed_commands[command_key] = (request_hash, receipt)
                self._anchored_ledger_version = ledger_state["version"]
                self._anchored_ledger_state_hash = _anchor_digest(ledger_state)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "CONFIRM_RESULT_UNKNOWN", "confirmation may be durable but its session handle was not persisted"
                ) from exc
        return receipt

    @_paper_operation
    def confirm_phase(self, *, command_key: str, order_id: str, resolution) -> dict:
        """Confirm a typed /8 phase event through the original Ledger/Session path."""
        from aq_next.data.paper_market_data import PhaseOrderResolution

        if type(command_key) is not str or not command_key:
            raise ApplicationRuntimeError("IDEMPOTENCY_KEY_REQUIRED", "command_key is required")
        # Locate first.  An existing command is handled by the Ledger's static
        # receipt reconstruction and must not require today's source rights,
        # trusted clock, or order eligibility.
        try:
            located = self._ledger.command_receipt(command_key)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise ApplicationRuntimeError(code, "phase confirmation receipt lookup failed") from exc
            raise ApplicationRuntimeError(
                "PHASE_CONSUMER_INTERNAL_ERROR",
                "phase confirmation receipt lookup failed",
            ) from exc

        if located.get("status") != "ABSENT":
            if self._session_store is None:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "phase confirmation has no Session handle")
            try:
                receipt = self._ledger.confirm_phase(
                    command_key,
                    located["request"]["expected_version"],
                    order_id,
                    resolution,
                )
                if type(resolution) is not PhaseOrderResolution:
                    raise ValueError("resolution unavailable")
                expected_payload = self._ledger.phase_expected_payload(
                    order_id,
                    resolution,
                    expected_version=located["request"]["expected_version"],
                )
                meta, rows = self._session_store.load()
                row = next((item for item in rows if item[0] == "confirmation:" + command_key), None)
                if row is None:
                    state = self._ledger.snapshot()
                    provisional = self._session_store.provisional_ledger_anchor()
                    if (
                        state.get("version") != receipt.get("version")
                        or provisional != (state.get("version"), _anchor_digest(state))
                    ):
                        raise ApplicationRuntimeError(
                            "CONFIRM_RESULT_UNKNOWN",
                            "committed phase confirmation lacks its exact Session handle",
                        )
                    self._assert_runtime_active(repair_key="confirmation:" + command_key)
                    self._session_store.record_confirmation(
                        command_key=command_key,
                        order_id=order_id,
                        event_evidence=expected_payload["evidence"],
                        receipt=receipt,
                        ledger_state=state,
                    )
                    self._session_store.clear_provisional_ledger_anchor()
                    self._anchored_ledger_version = state["version"]
                    self._anchored_ledger_state_hash = _anchor_digest(state)
                else:
                    _key, kind, body, _binding_hash, _seq = row
                    binding = body.get("binding") if type(body) is dict else None
                    if (
                        kind != "CONFIRMATION"
                        or type(body) is not dict
                        or set(body) != {"receipt", "event_evidence", "binding"}
                        or body.get("receipt") != receipt
                        or body.get("event_evidence") != expected_payload["evidence"]
                        or type(binding) is not dict
                        or binding.get("session_id") != meta.get("session_id")
                        or binding.get("profile_binding") != meta.get("profile_binding")
                        or binding.get("account_id") != meta.get("account_id")
                        or binding.get("mode") != "PAPER"
                        or binding.get("command_key") != command_key
                        or binding.get("order_id") != order_id
                        or binding.get("event_evidence_hash") != _fingerprint(expected_payload["evidence"])
                        or binding.get("receipt_hash") != _fingerprint(receipt)
                        or binding.get("ledger_version") != receipt.get("version")
                        or type(binding.get("ledger_state_hash")) is not str
                    ):
                        raise ApplicationRuntimeError(
                            "CONFIRM_RESULT_UNKNOWN", "phase confirmation Session handle does not match its Ledger receipt",
                        )
                    self._assert_runtime_active(repair_key="confirmation:" + command_key)
                request_hash = _fingerprint({
                    "order_id": order_id,
                    "event_evidence": expected_payload["evidence"],
                })
                self._confirmed_commands[command_key] = (request_hash, receipt)
                return receipt
            except ApplicationRuntimeError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                    raise ApplicationRuntimeError(code, "phase confirmation replay could not be verified") from exc
                raise ApplicationRuntimeError(
                    "PHASE_CONSUMER_INTERNAL_ERROR",
                    "phase confirmation replay could not be verified",
                ) from exc

        # A non-PRESENT result is display-only.  It never consumes a plan or
        # touches the Ledger's financial projection.
        if type(resolution) is not PhaseOrderResolution:
            raise ApplicationRuntimeError("PHASE_RESOLUTION_REQUIRED", "a typed phase resolution is required")
        if resolution.result.status != "PRESENT":
            return resolution.diagnostic()
        if order_id != resolution.order_id or resolution.ledger_version != located.get("ledger_version"):
            raise ApplicationRuntimeError("PHASE_REQUEST_BINDING_MISMATCH", "phase resolution is not bound to this Ledger version")
        if self._session_store is None:
            raise ApplicationRuntimeError("PHASE_SESSION_REQUIRED", "typed phase confirmation requires a durable Session")
        self._assert_runtime_active(repair_key="confirmation:" + command_key)
        try:
            receipt = self._coordinator.confirm_phase(command_key, order_id, resolution)
            expected_payload = self._ledger.phase_expected_payload(order_id, resolution)
            state = self._ledger.snapshot()
            if type(receipt.get("version")) is not int or state.get("version") != receipt["version"]:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "Ledger advanced before phase confirmation could be anchored")
            self._session_store.record_confirmation(
                command_key=command_key,
                order_id=order_id,
                event_evidence=expected_payload["evidence"],
                receipt=receipt,
                ledger_state=state,
            )
            self._session_store.clear_provisional_ledger_anchor()
            self._anchored_ledger_version = state["version"]
            self._anchored_ledger_state_hash = _anchor_digest(state)
            request_hash = _fingerprint({
                "order_id": order_id,
                "event_evidence": expected_payload["evidence"],
            })
            self._confirmed_commands[command_key] = (request_hash, receipt)
            return receipt
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise ApplicationRuntimeError(code, "typed phase confirmation failed") from exc
            raise ApplicationRuntimeError(
                "PHASE_CONSUMER_INTERNAL_ERROR",
                "typed phase confirmation failed",
            ) from exc

    @_paper_operation
    def confirm_phase_order_v2(
        self, *, command_key: str, order_id: str, resolution=None,
    ) -> dict:
        """Confirm a typed `/9` result through the original Ledger and Session.

        Receipt lookup is first.  A committed command is rebuilt from its
        immutable `/9` audit projection, so restart/retry does not require a
        live event resolver or a reusable selection/source capability.
        """
        from aq_next.data.paper_market_data import PhaseOrderResolutionV2

        if type(command_key) is not str or not command_key:
            raise ApplicationRuntimeError("IDEMPOTENCY_KEY_REQUIRED", "command_key is required")
        try:
            located = self._ledger.command_receipt(command_key)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise ApplicationRuntimeError(code, "phase confirmation receipt lookup failed") from exc
            raise ApplicationRuntimeError(
                "PHASE_CONSUMER_INTERNAL_ERROR", "phase confirmation receipt lookup failed",
            ) from exc

        if located.get("status") != "ABSENT":
            if self._session_store is None:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "phase confirmation has no Session handle")
            try:
                request = located.get("request")
                version = request.get("expected_version") if type(request) is dict else None
                if type(version) is not int or version < 0:
                    raise ApplicationRuntimeError("IDEMPOTENCY_CONFLICT", "phase receipt version is invalid")
                payload = request.get("payload")
                if type(payload) is not dict:
                    raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "phase receipt payload is invalid")
                if payload.get("action") != "CONFIRM_PHASE_V2" or payload.get("order_id") != order_id:
                    raise ApplicationRuntimeError("IDEMPOTENCY_CONFLICT", "phase receipt command or order differs")
                receipt = self._ledger.confirm_phase_order_v2(
                    command_key, version, order_id, resolution,
                )
                expected_payload = self._ledger.phase_expected_payload_v2(
                    order_id, None, expected_version=version, command_key=command_key,
                )
                evidence = expected_payload.get("evidence")
                if type(evidence) is not dict:
                    raise ValueError("phase evidence receipt is invalid")
                meta, rows = self._session_store.load()
                row = next((item for item in rows if item[0] == "confirmation:" + command_key), None)
                if row is None:
                    state = self._ledger.snapshot()
                    provisional = self._session_store.provisional_ledger_anchor()
                    if (
                        state.get("version") != receipt.get("version")
                        or provisional != (state.get("version"), _anchor_digest(state))
                    ):
                        raise ApplicationRuntimeError(
                            "CONFIRM_RESULT_UNKNOWN",
                            "committed phase confirmation lacks its exact Session handle",
                        )
                    self._assert_runtime_active(repair_key="confirmation:" + command_key)
                    self._session_store.record_confirmation(
                        command_key=command_key,
                        order_id=order_id,
                        event_evidence=evidence,
                        receipt=receipt,
                        ledger_state=state,
                    )
                    self._session_store.clear_provisional_ledger_anchor()
                    self._anchored_ledger_version = state["version"]
                    self._anchored_ledger_state_hash = _anchor_digest(state)
                else:
                    _key, kind, body, _binding_hash, _seq = row
                    binding = body.get("binding") if type(body) is dict else None
                    if (
                        kind != "CONFIRMATION"
                        or type(body) is not dict
                        or set(body) != {"receipt", "event_evidence", "binding"}
                        or body.get("receipt") != receipt
                        or body.get("event_evidence") != evidence
                        or type(binding) is not dict
                        or binding.get("session_id") != meta.get("session_id")
                        or binding.get("profile_binding") != meta.get("profile_binding")
                        or binding.get("account_id") != meta.get("account_id")
                        or binding.get("mode") != "PAPER"
                        or binding.get("command_key") != command_key
                        or binding.get("order_id") != order_id
                        or binding.get("event_evidence_hash") != _fingerprint(evidence)
                        or binding.get("receipt_hash") != _fingerprint(receipt)
                        or binding.get("ledger_version") != receipt.get("version")
                        or type(binding.get("ledger_state_hash")) is not str
                    ):
                        raise ApplicationRuntimeError(
                            "CONFIRM_RESULT_UNKNOWN", "phase Session handle does not match its Ledger receipt",
                        )
                    self._assert_runtime_active(repair_key="confirmation:" + command_key)
                request_hash = _fingerprint({"order_id": order_id, "event_evidence": evidence})
                self._confirmed_commands[command_key] = (request_hash, receipt)
                return receipt
            except ApplicationRuntimeError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                    raise ApplicationRuntimeError(code, "phase confirmation replay could not be verified") from exc
                raise ApplicationRuntimeError(
                    "PHASE_CONSUMER_INTERNAL_ERROR", "phase confirmation replay could not be verified",
                ) from exc

        if type(resolution) is not PhaseOrderResolutionV2:
            raise ApplicationRuntimeError("PHASE_RESOLUTION_REQUIRED", "a typed `/9` resolution is required")
        if resolution.evidence_result.status not in {"PRESENT", "NO_EVENT"}:
            return resolution.diagnostic()
        if order_id != resolution.order_id or resolution.ledger_version != located.get("ledger_version"):
            raise ApplicationRuntimeError(
                "PHASE_REQUEST_BINDING_MISMATCH", "phase resolution is not bound to this Ledger version",
            )
        if self._session_store is None:
            raise ApplicationRuntimeError("PHASE_SESSION_REQUIRED", "typed phase confirmation requires a durable Session")
        self._assert_runtime_active(repair_key="confirmation:" + command_key)
        try:
            receipt = self._coordinator.confirm_phase_order_v2(
                command_key, resolution.ledger_version, order_id, resolution,
            )
            expected_payload = self._ledger.phase_expected_payload_v2(
                order_id, None, expected_version=resolution.ledger_version,
                command_key=command_key,
            )
            state = self._ledger.snapshot()
            if type(receipt.get("version")) is not int or state.get("version") != receipt["version"]:
                raise ApplicationRuntimeError(
                    "CONFIRM_RESULT_UNKNOWN", "Ledger advanced before phase confirmation could be anchored",
                )
            evidence = expected_payload.get("evidence")
            if type(evidence) is not dict:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "phase evidence projection is invalid")
            self._session_store.record_confirmation(
                command_key=command_key,
                order_id=order_id,
                event_evidence=evidence,
                receipt=receipt,
                ledger_state=state,
            )
            self._session_store.clear_provisional_ledger_anchor()
            self._anchored_ledger_version = state["version"]
            self._anchored_ledger_state_hash = _anchor_digest(state)
            request_hash = _fingerprint({"order_id": order_id, "event_evidence": evidence})
            self._confirmed_commands[command_key] = (request_hash, receipt)
            return receipt
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise ApplicationRuntimeError(code, "typed phase confirmation failed") from exc
            raise ApplicationRuntimeError(
                "PHASE_CONSUMER_INTERNAL_ERROR", "typed phase confirmation failed",
            ) from exc

    @_paper_operation
    def confirm_phase_terminal_order_v2(
        self, *, command_key: str, order_id: str, resolution=None,
    ) -> dict:
        """Persist or receipt-first recover a `/13` terminal proof.

        A terminal proof is a fresh owner capability for the already accepted
        order.  The exact proof stays process-local; Session stores the
        canonical request/evidence projection and the original Ledger receipt.
        A committed retry reconstructs those bytes without reissuing source.
        """
        from aq_next.data.paper_market_data import PhaseOrderTerminalOrderResolutionV2

        if type(command_key) is not str or not command_key:
            raise ApplicationRuntimeError("IDEMPOTENCY_KEY_REQUIRED", "command_key is required")
        try:
            located = self._ledger.command_receipt(command_key)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise ApplicationRuntimeError(code, "terminal receipt lookup failed") from exc
            raise ApplicationRuntimeError("PHASE_CONSUMER_INTERNAL_ERROR", "terminal receipt lookup failed") from exc

        if located.get("status") != "ABSENT":
            if self._session_store is None:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "terminal confirmation has no Session handle")
            try:
                request = located.get("request")
                version = request.get("expected_version") if type(request) is dict else None
                if type(version) is not int or version < 0:
                    raise ApplicationRuntimeError("IDEMPOTENCY_CONFLICT", "terminal receipt version is invalid")
                receipt = self._ledger.confirm_phase_terminal_order_v2(
                    command_key, version, order_id, None,
                )
                expected_payload = self._ledger.phase_terminal_expected_payload_v2(
                    order_id, None, command_key=command_key, expected_version=version,
                )
                evidence = expected_payload.get("evidence")
                if type(evidence) is not dict:
                    raise ValueError("terminal evidence projection is invalid")
                meta, rows = self._session_store.load()
                row = next((item for item in rows if item[0] == "confirmation:" + command_key), None)
                if row is None:
                    state = self._ledger.snapshot()
                    provisional = self._session_store.provisional_ledger_anchor()
                    if (
                        state.get("version") != receipt.get("version")
                        or provisional != (state.get("version"), _anchor_digest(state))
                    ):
                        raise ApplicationRuntimeError(
                            "CONFIRM_RESULT_UNKNOWN",
                            "committed terminal confirmation lacks its exact Session handle",
                        )
                    self._assert_runtime_active(repair_key="confirmation:" + command_key)
                    self._session_store.record_confirmation(
                        command_key=command_key, order_id=order_id,
                        event_evidence=evidence, receipt=receipt, ledger_state=state,
                    )
                    self._session_store.clear_provisional_ledger_anchor()
                    self._anchored_ledger_version = state["version"]
                    self._anchored_ledger_state_hash = _anchor_digest(state)
                else:
                    _key, kind, body, _binding_hash, _seq = row
                    binding = body.get("binding") if type(body) is dict else None
                    if (
                        kind != "CONFIRMATION" or type(body) is not dict
                        or set(body) != {"receipt", "event_evidence", "binding"}
                        or body.get("receipt") != receipt or body.get("event_evidence") != evidence
                        or type(binding) is not dict
                        or binding.get("session_id") != meta.get("session_id")
                        or binding.get("profile_binding") != meta.get("profile_binding")
                        or binding.get("account_id") != meta.get("account_id")
                        or binding.get("mode") != "PAPER"
                        or binding.get("command_key") != command_key
                        or binding.get("order_id") != order_id
                        or binding.get("event_evidence_hash") != _fingerprint(evidence)
                        or binding.get("receipt_hash") != _fingerprint(receipt)
                        or binding.get("ledger_version") != receipt.get("version")
                        or type(binding.get("ledger_state_hash")) is not str
                    ):
                        raise ApplicationRuntimeError(
                            "CONFIRM_RESULT_UNKNOWN", "terminal Session handle does not match its Ledger receipt",
                        )
                    self._assert_runtime_active(repair_key="confirmation:" + command_key)
                request_hash = _fingerprint({"order_id": order_id, "event_evidence": evidence})
                self._confirmed_commands[command_key] = (request_hash, receipt)
                return receipt
            except ApplicationRuntimeError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                    raise ApplicationRuntimeError(code, "terminal receipt replay could not be verified") from exc
                raise ApplicationRuntimeError(
                    "PHASE_CONSUMER_INTERNAL_ERROR", "terminal receipt replay could not be verified",
                ) from exc

        if (
            type(order_id) is not str or not order_id
            or type(resolution) is not PhaseOrderTerminalOrderResolutionV2
            or resolution.order_id != order_id
            or resolution.result.status != "QUALIFIED"
        ):
            raise ApplicationRuntimeError("PHASE_TERMINAL_RESOLUTION_REQUIRED", "a fresh typed terminal proof is required")
        if self._session_store is None:
            raise ApplicationRuntimeError("PHASE_SESSION_REQUIRED", "typed terminal confirmation requires a durable Session")
        self._assert_runtime_active(repair_key="confirmation:" + command_key)
        try:
            before = self._ledger.snapshot()
            if before.get("version") != resolution.ledger_version:
                raise ApplicationRuntimeError("PHASE_LEDGER_VERSION_CHANGED", "terminal Ledger version changed")
            expected_payload = self._ledger.phase_terminal_expected_payload_v2(
                order_id, resolution, command_key=command_key,
                expected_version=resolution.ledger_version, ledger_snapshot=before,
            )
            receipt = self._coordinator.confirm_phase_terminal_order_v2(
                command_key, resolution.ledger_version, order_id, resolution,
            )
            state = self._ledger.snapshot()
            if type(receipt.get("version")) is not int or state.get("version") != receipt["version"]:
                raise ApplicationRuntimeError(
                    "CONFIRM_RESULT_UNKNOWN", "Ledger advanced before terminal confirmation could be anchored",
                )
            evidence = expected_payload.get("evidence")
            if type(evidence) is not dict:
                raise ApplicationRuntimeError("CONFIRM_RESULT_UNKNOWN", "terminal evidence projection is invalid")
            self._session_store.record_confirmation(
                command_key=command_key, order_id=order_id,
                event_evidence=evidence, receipt=receipt, ledger_state=state,
            )
            self._session_store.clear_provisional_ledger_anchor()
            self._anchored_ledger_version = state["version"]
            self._anchored_ledger_state_hash = _anchor_digest(state)
            request_hash = _fingerprint({"order_id": order_id, "event_evidence": evidence})
            self._confirmed_commands[command_key] = (request_hash, receipt)
            return receipt
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise ApplicationRuntimeError(code, "typed terminal confirmation failed") from exc
            raise ApplicationRuntimeError("PHASE_CONSUMER_INTERNAL_ERROR", "typed terminal confirmation failed") from exc

    @staticmethod
    def _lifecycle_request(payload):
        return dict(action="CANCEL_ORDER" if payload["action"] == "CANCEL" else "REPLACE_ORDER",
                    order_id=payload["order_id"], terms=payload.get("terms"))

    @_paper_operation
    def _order_lifecycle_command(
        self,
        *,
        action: str,
        command_key: str,
        order_id: str,
        replace_terms=None,
        cancellation_owner=None,
    ) -> dict:
        """Cancel or replace one pending Paper order through the same fence.

        The ledger owns the eligibility rules (pending, before freeze, tail
        enabled) and releases the reservation atomically; this method only adds
        the runtime boundary: the repair key, the idempotency replay cache and
        the durable session handle that the status anchor reads.
        """
        if not isinstance(command_key, str) or not command_key:
            raise ApplicationRuntimeError("ORDER_COMMAND_KEY_INVALID", "command_key is required")
        if not isinstance(order_id, str) or not order_id:
            raise ApplicationRuntimeError("ORDER_ID_INVALID", "order_id is required")
        self._assert_runtime_active(repair_key=f"control:{action}:{command_key}")
        request_body = {
            "action": action, "order_id": order_id,
            "terms": None if replace_terms is None else replace_terms.persisted(),
        }
        market_cursor = self._bound_replay_cancel_cursor(order_id) if action == "CANCEL_ORDER" else None
        if market_cursor is not None:
            request_body["market_cursor"] = market_cursor
        request_hash = _fingerprint(request_body)
        replay = self._confirmed_commands.get(command_key)
        if replay is not None:
            if replay[0] != request_hash:
                raise ApplicationRuntimeError(
                    "ORDER_REPLAY_CONFLICT", "order command key cannot be replayed with changed input"
                )
            return replay[1]
        try:
            if action == "CANCEL_ORDER":
                receipt = self._coordinator.cancel_order(
                    command_key, order_id, cancellation_owner=cancellation_owner,
                    market_cursor=market_cursor,
                )
            else:
                receipt = self._coordinator.replace_order(
                    command_key, order_id, replace_terms,
                    cancellation_owner=cancellation_owner,
                )
        except Exception as exc:
            if isinstance(exc, ApplicationRuntimeError):
                raise
            raise ApplicationRuntimeError(
                f"{action}_REJECTED", str(getattr(exc, "args", [exc])[0])
            ) from exc
        ledger_state = self._ledger.snapshot()
        if type(receipt.get("version")) is not int or ledger_state["version"] != receipt["version"]:
            raise ApplicationRuntimeError(
                "ORDER_RESULT_UNKNOWN", "the order may be durable but its ledger version was not anchored"
            )
        if self._session_store is not None:
            try:
                self._session_store.record_control(
                    action=action,
                    control_key=command_key,
                    receipt=receipt,
                    ledger_state=ledger_state,
                )
                self._session_store.clear_provisional_ledger_anchor()
                self._confirmed_commands[command_key] = (request_hash, receipt)
                self._anchored_ledger_version = ledger_state["version"]
                self._anchored_ledger_state_hash = _anchor_digest(ledger_state)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "ORDER_RESULT_UNKNOWN", "the order may be durable but its session handle was not persisted"
                ) from exc
        return receipt

    @_paper_operation
    def cancel_order(self, *, command_key: str, order_id: str, cancellation_owner=None) -> dict:
        """Cancel one pending Paper order and release its reservation."""
        return self._order_lifecycle_command(
            action="CANCEL_ORDER", command_key=command_key, order_id=order_id,
            cancellation_owner=cancellation_owner,
        )

    @_paper_operation
    def replace_order(self, *, command_key: str, order_id: str, terms, cancellation_owner=None) -> dict:
        """Replace one pending Paper order; the old order is marked REPLACED."""
        return self._order_lifecycle_command(
            action="REPLACE_ORDER", command_key=command_key, order_id=order_id,
            replace_terms=terms, cancellation_owner=cancellation_owner,
        )

    @staticmethod
    def _manual_preview_request(request, *, confirm=False):
        code = (
            "MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID"
            if confirm else "MANUAL_ORDER_PREVIEW_REQUEST_INVALID"
        )
        if type(request) is not dict:
            raise ApplicationRuntimeError(code, "request must be an object")
        body = dict(request)
        schema = (
            "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"
            if confirm else "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
        )
        common = {"schema", "command_key"}
        if confirm:
            required = common | {
                "preview_id", "preview_digest", "expected_account_id",
                "expected_ledger_version",
            }
            if set(body) != required or body.get("schema") != schema:
                raise ApplicationRuntimeError(code, "confirmation must identify one exact preview")
            account_key = "expected_account_id"
            version_key = "expected_ledger_version"
        else:
            required = common | {
                "operation", "account_id", "expected_ledger_version",
            }
            operation = body.get("operation")
            operation_fields = {
                "SUBMIT": ({"instrument_id", "side", "quantity"}, {"limit_price", "phase_id"}),
                "CANCEL": ({"order_id"}, set()),
                "REPLACE": ({"order_id", "quantity"}, {"limit_price"}),
                "CLOSE_AVAILABLE": (set(), set()),
            }
            fields = operation_fields.get(operation) if type(operation) is str else None
            if fields is None:
                raise ApplicationRuntimeError(code, "operation must be SUBMIT, CANCEL, REPLACE, or CLOSE_AVAILABLE")
            required |= fields[0]
            allowed = required | fields[1]
            if set(body) - allowed or not required.issubset(body) or body.get("schema") != schema:
                raise ApplicationRuntimeError(code, "request fields do not match the selected operation")
            account_key = "account_id"
            version_key = "expected_ledger_version"
            if operation == "SUBMIT":
                instrument = body.get("instrument_id")
                side = body.get("side")
                quantity = body.get("quantity")
                if (type(instrument) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", instrument)
                        or type(side) is not str or side not in {"BUY", "SELL"}
                        or type(quantity) is not int or not 1 <= quantity <= 1_000_000_000):
                    raise ApplicationRuntimeError(code, "submit terms are invalid")
                if "phase_id" in body:
                    phase = body["phase_id"]
                    if phase is not None and (
                        type(phase) is not str or phase not in {
                            "CONTINUOUS", "OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH",
                        }
                    ):
                        raise ApplicationRuntimeError(code, "phase_id is unsupported")
            elif operation == "REPLACE":
                if type(body.get("quantity")) is not int or not 1 <= body["quantity"] <= 1_000_000_000:
                    raise ApplicationRuntimeError(code, "replacement quantity is invalid")
            if operation in {"CANCEL", "REPLACE"}:
                if type(body.get("order_id")) is not str or not re.fullmatch(
                    r"O-[0-9a-f]{24}", body["order_id"]
                ):
                    raise ApplicationRuntimeError(code, "order_id is invalid")
            if operation in {"SUBMIT", "REPLACE"} and "limit_price" in body:
                price = body["limit_price"]
                if price is not None:
                    try:
                        parsed = Decimal(price) if type(price) is str else None
                    except Exception as exc:
                        raise ApplicationRuntimeError(code, "limit_price is invalid") from exc
                    if parsed is None or not parsed.is_finite() or parsed <= 0:
                        raise ApplicationRuntimeError(code, "limit_price is invalid")
        command_key = body.get("command_key")
        if (type(command_key) is not str or not 1 <= len(command_key) <= 256
                or any(ord(char) < 0x20 for char in command_key)):
            raise ApplicationRuntimeError(code, "command_key is invalid")
        account_id = body.get(account_key)
        if (type(account_id) is not str or not 1 <= len(account_id) <= 128
                or any(ord(char) < 0x20 for char in account_id)):
            raise ApplicationRuntimeError(code, "account binding is invalid")
        version = body.get(version_key)
        if type(version) is not int or version < 0:
            raise ApplicationRuntimeError(code, "expected_ledger_version is invalid")
        if confirm:
            for field in ("preview_id", "preview_digest"):
                value = body.get(field)
                if (type(value) is not str or not value or len(value) > 256
                        or any(ord(char) < 0x20 for char in value)):
                    raise ApplicationRuntimeError(code, f"{field} is invalid")
        return body

    @staticmethod
    def _manual_preview_refusal(status, code, *, operation=None, preview_id=None):
        result = {
            "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW/1",
            "status": status,
            "error_code": code,
            "preview_id": preview_id,
            "preview_digest": None,
            "confirmable": False,
        }
        if code == "MANUAL_ORDER_PREVIEW_NOT_READY":
            result["reason"] = "COORDINATOR_OWNER_NOT_IMPLEMENTED"
        if operation is not None:
            result["operation"] = operation
        return result

    def _manual_preview_owner_method(self, name):
        coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
        if (not isinstance(coordinator, PaperCoordinator)
                or getattr(coordinator, "ledger", None) is not self._ledger
                or not callable(getattr(coordinator, name, None))):
            return None
        return getattr(self._coordinator, name, None)

    def _manual_daily_scope_owners(self):
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import PaperRuntimeResources
        from aq_next.paper_scheduler import PaperScheduler

        raw = getattr(self._coordinator, "_coordinator", self._coordinator)
        validator = getattr(self, "_daily_scope_task_validator", None)
        application = getattr(validator, "__self__", None)
        scheduler = self._emergency_control_owner
        resources = getattr(application, "_runtime_qualification_resources", None)
        quote = getattr(raw, "_price_resolver", None)
        market = getattr(quote, "__self__", None)
        if (
            not isinstance(raw, PaperCoordinator) or raw.ledger is not self._ledger
            or not callable(validator)
            or type(application) is not PaperApplication
            or getattr(validator, "__func__", None)
                is not PaperApplication._resolve_daily_scope_task_context
            or application._runtime is not self
            or application._spec is not self._daily_research_spec
            or application._spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or application._closed or application._closing
            or type(scheduler) is not PaperScheduler
            or application._scheduler is not scheduler
            or scheduler._profile_lease is not self.profile_lease
            or application._profile_lease is not self.profile_lease
            or type(resources) is not PaperRuntimeResources
            or type(market) is not ObservedPaperMarketData
            or getattr(quote, "__func__", None) is not ObservedPaperMarketData.price_for
            or market._runtime is not self
            or application._runtime_execution_owner is not market
        ):
            raise LedgerError("PAPER_DAILY_SCOPE_MANUAL_OWNER_INVALID")
        try:
            bound_quote, bound_market = PaperRuntimeResources.execution_consumers_binding(
                resources, application=application,
                profile_lease=self.profile_lease,
                execution_policy=application._spec.policy,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str else "PAPER_DAILY_SCOPE_MANUAL_OWNER_INVALID",
            ) from exc
        if (bound_market is not market
                or getattr(bound_quote, "__self__", None) is not market
                or getattr(bound_quote, "__func__", None) is not ObservedPaperMarketData.price_for):
            raise LedgerError("PAPER_DAILY_SCOPE_MANUAL_OWNER_INVALID")
        return raw, application, resources, market

    def _manual_daily_scope_frozen_exit_resume_policy(
        self, *, application, selected, binding, current_risk_policy,
        policy_id, calendar_id,
    ):
        """Revalidate a frozen close /11 only after its exact child receipts."""
        from aq_next.daily_scope_exit import resolve_daily_scope_held_exit_contexts
        from aq_next.daily_scope_exit_archive import (
            DailyHeldExitBinding, read_daily_held_exit_binding,
        )
        from aq_next.daily_scope_exit_preparation import EXIT_BIND_COMMAND_PREFIX
        from aq_next.execution.coordinator import manual_daily_scope_execution_policy
        from aq_next.execution.daily_held_exit import daily_held_exit_capability

        if (type(binding) is not DailyHeldExitBinding
                or self._session_store is None
                or application._runtime is not self
                or application._spec is not self._daily_research_spec):
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        archived = read_daily_held_exit_binding(
            self._snapshot_store, binding.binding_id,
            expected_account_id=application._spec.account_id,
            expected_configuration_digest=application._spec.account_configuration_digest,
        )
        if archived != binding or archived.policy.policy_id != policy_id:
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        live = resolve_daily_scope_held_exit_contexts(
            ledger=self._ledger, scheduler=application._scheduler,
            snapshot_store=self._snapshot_store, root_spec=application._spec,
            reading=selected.reading,
        )
        if live.account_context != selected:
            raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
        block = daily_held_exit_capability(archived.policy.manifest())
        if (archived.scope_id != selected.scope.scope_id
                or archived.configuration_digest != application._spec.account_configuration_digest
                or archived.calendar_id != calendar_id
                or tuple(archived.trading_days) != tuple(selected.scope.trading_days)
                or not {lot.instrument_id for lot in live.lots}.issubset(
                    set(block["held_instrument_ids"])
                )
                or not {lot.originating_order_id for lot in live.lots}.issubset(
                    set(archived.origin_order_ids)
                )):
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        key = EXIT_BIND_COMMAND_PREFIX + archived.binding_id.removeprefix(
            "daily-held-exit-binding-",
        )
        state = self._ledger.snapshot()
        receipt = self._ledger.command_receipt(key)
        expected_payload = {
            "action": "BIND_EXECUTION_POLICY", "policy_id": policy_id,
            "calendar_id": calendar_id,
            "policy_digest": hashlib.sha256(
                canonical(archived.policy.manifest()).encode("utf-8")
            ).hexdigest(),
            "calendar_days": list(archived.trading_days),
        }
        request, result = receipt.get("request"), receipt.get("result")
        if (receipt.get("status") != "COMMITTED"
                or receipt.get("action") != "BIND_EXECUTION_POLICY"
                or type(request) is not dict or request.get("payload") != expected_payload
                or type(request.get("expected_version")) is not int
                or type(result) is not dict or result.get("status") != "BOUND"
                or type(result.get("version")) is not int
                or result.get("policy_id") != policy_id
                or result.get("calendar_id") != calendar_id
                or result.get("version") != request["expected_version"] + 1
                or result.get("version") > state.get("version")):
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        facts = self._ledger.event_facts(command_key=key)
        rows = facts.get("rows") if type(facts) is dict else None
        if type(rows) is not list or len(rows) != 1:
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        event = rows[0].get("body") if type(rows[0]) is dict else None
        details = event.get("details") if type(event) is dict else None
        command = details.get("command") if type(details) is dict else None
        if (type(event) is not dict or event.get("action") != "BIND_EXECUTION_POLICY"
                or event.get("version") != result["version"]
                or type(command) is not dict or command.get("key") != key
                or command.get("body") != canonical(request)
                or command.get("result") != canonical(result)
                or details.get("payload") != expected_payload):
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        session_receipt = self._session_store.load_control_receipt(
            action="BIND_EXECUTION_POLICY", control_key=key,
        )
        if session_receipt != result:
            raise LedgerError("DAILY_HELD_EXIT_RESUME_BINDING_INVALID")
        policy = manual_daily_scope_execution_policy(
            self._ledger, selected, policy_id=policy_id, calendar_id=calendar_id,
            held_exit_binding=archived, current_risk_policy=current_risk_policy,
        )
        return policy

    def _manual_daily_scope_exit_session_receipt_current(self, binding):
        """Require the original Session control receipt for a selected exit bind."""
        from aq_next.daily_scope_exit_archive import DailyHeldExitBinding
        from aq_next.daily_scope_exit_preparation import EXIT_BIND_COMMAND_PREFIX

        if type(binding) is not DailyHeldExitBinding or self._session_store is None:
            raise LedgerError("DAILY_HELD_EXIT_VERSION_BIND_MISMATCH")
        key = EXIT_BIND_COMMAND_PREFIX + binding.binding_id.removeprefix(
            "daily-held-exit-binding-",
        )
        receipt = self._ledger.command_receipt(key)
        session_receipt = self._session_store.load_control_receipt(
            action="BIND_EXECUTION_POLICY", control_key=key,
        )
        result = receipt.get("result")
        if (receipt.get("status") != "COMMITTED"
                or receipt.get("action") != "BIND_EXECUTION_POLICY"
                or type(result) is not dict
                or result.get("status") != "BOUND"
                or result.get("policy_id") != binding.policy.policy_id
                or result.get("calendar_id") != binding.calendar_id
                or session_receipt != result):
            raise LedgerError("DAILY_HELD_EXIT_VERSION_BIND_MISMATCH")
        return True

    def _manual_daily_scope_preflight(
        self, *, context, policy_id, calendar_id, preset_binding,
        bind_preset, expected_binding=None, expected_ledger_state=None,
        allow_book_change=False, allow_position_change_ids=(),
        instrument_id=None, side=None, daily_exit_binding=None,
        allow_frozen_exit_resume=False, manual_scope_fence=None,
    ):
        from aq_next.daily_scope_account import DailyScopeAccountContext
        from aq_next.execution.coordinator import (
            manual_daily_scope_binding,
            manual_daily_scope_binding_status,
        )
        from aq_next.paper_application import PaperApplication

        raw, application, _resources, _market = self._manual_daily_scope_owners()
        selector = getattr(application, "_resolve_daily_scope_account_context", None)
        if (type(context) is not DailyScopeAccountContext
                or getattr(selector, "__self__", None) is not application
                or getattr(selector, "__func__", None)
                    is not PaperApplication._resolve_daily_scope_account_context):
            raise LedgerError("PAPER_DAILY_SCOPE_MANUAL_CONTEXT_INVALID")
        try:
            selected = selector(reading=context.reading)
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str else "PAPER_DAILY_SCOPE_MANUAL_CONTEXT_INVALID",
            ) from exc
        account_id = self._ledger.snapshot().get("account_id")
        supplied_binding = manual_daily_scope_binding(context, account_id=account_id)
        current_binding = manual_daily_scope_binding(selected, account_id=account_id)
        proof_scoped_book_change = False
        if manual_scope_fence is not None:
            from aq_next.daily_scope_source import _manual_pending_context_delta_matches

            proof_scoped_book_change = _manual_pending_context_delta_matches(
                context, selected, view=manual_scope_fence.view,
                fence=manual_scope_fence,
            )
        binding_allow_book_change = allow_book_change or proof_scoped_book_change
        mismatch = manual_daily_scope_binding_status(
            supplied_binding, current_binding,
            allow_book_change=binding_allow_book_change,
            allow_position_change_ids=allow_position_change_ids,
        )
        if mismatch is not None:
            raise LedgerError(mismatch[1])
        if expected_binding is not None:
            mismatch = manual_daily_scope_binding_status(
                expected_binding, current_binding,
                allow_book_change=binding_allow_book_change,
                allow_position_change_ids=allow_position_change_ids,
            )
            if mismatch is not None:
                raise LedgerError(mismatch[1])
        state = self._ledger.snapshot()
        state_digest = hashlib.sha256(canonical(state).encode("utf-8")).hexdigest()
        if (current_binding["account_id"] != state.get("account_id")
                or current_binding["ledger_version"] != state.get("version")
                or current_binding["ledger_state_digest"] != state_digest):
            raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
        if expected_ledger_state is not None:
            expected_digest = hashlib.sha256(
                canonical(expected_ledger_state).encode("utf-8")
            ).hexdigest()
            if (expected_ledger_state.get("account_id") != state.get("account_id")
                    or expected_ledger_state.get("version") != state.get("version")
                    or expected_digest != state_digest):
                raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
        from aq_next.execution.coordinator import (
            manual_daily_scope_execution_policy, manual_daily_scope_exit_binding,
        )
        from aq_next.daily_scope_exit_selection import (
            resolve_registered_daily_held_exit_bindings,
        )
        from aq_next.execution.paper_default_policy import PaperDefaultPolicy, instrument_key

        days = tuple(selected.scope.trading_days)
        if side == "BUY":
            from aq_next.execution.paper_default_policy import instrument_key

            scope_members = {instrument_key(symbol) for symbol in selected.scope.symbols}
            if (type(instrument_id) is not str
                    or instrument_key(instrument_id) not in scope_members):
                raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BUY_INSTRUMENT_OUTSIDE_SCOPE")
        parsed_preset = raw._manual_preview_preset_binding(
            preset_binding, bind_preset=bind_preset,
        )
        if not bind_preset or parsed_preset is None:
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
        # Manual orders use the last consumed approval between rounds. The
        # automatic callback validator deliberately requires a RUNNING task
        # and cannot authorize this separate original manual-order path.
        try:
            activation = PaperApplication._manual_order_active_binding(application)
            if canonical(activation) != canonical(parsed_preset.get("activation_binding")):
                raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
            expected_policy, expected_calendar, expected_preset = (
                PaperApplication._manual_order_preset_context(
                    application, activation, daily_scope_context=selected,
                    manual_scope_fence=manual_scope_fence,
                )
            )
            if (expected_policy != parsed_preset.get("policy_id")
                    or expected_calendar != parsed_preset.get("calendar_id")
                    or canonical(expected_preset) != canonical(parsed_preset)
                    or canonical(PaperApplication._manual_order_active_binding(application))
                        != canonical(activation)):
                raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str else "PAPER_PRESET_ACTIVATION_STALE",
            ) from exc
        ordinary_policy = self._ledger.policies.get(expected_policy)
        ordinary_digest = (
            hashlib.sha256(canonical(ordinary_policy.manifest()).encode("utf-8")).hexdigest()
            if type(ordinary_policy) is PaperDefaultPolicy else None
        )
        ordinary_calendar_digest = hashlib.sha256(
            canonical(list(self._ledger.calendars.get(expected_calendar, ()))).encode("utf-8")
        ).hexdigest()
        if (selected.root_configuration_digest != application._spec.account_configuration_digest
                or selected.scope.calendar_id != expected_calendar
                or tuple(selected.schedule.trading_days) != days
                or type(ordinary_policy) is not PaperDefaultPolicy
                or parsed_preset.get("policy_manifest_digest") != ordinary_digest
                or parsed_preset.get("calendar_digest") != ordinary_calendar_digest
                or tuple(self._ledger.calendars.get(expected_calendar, ())) != days
                or state.get("calendar_bindings", {}).get(expected_calendar) != list(days)):
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")

        members = {
            instrument_key(symbol) for symbol in selected.scope.symbols
        }
        target_excluded = (
            side == "SELL" and type(instrument_id) is str
            and instrument_key(instrument_id) not in members
            and instrument_key(instrument_id) in {
                instrument_key(value) for value in selected.held_instrument_ids
            }
        )
        close_available = instrument_id is None and side is None
        held_outside = any(
            instrument_key(value) not in members
            for value in selected.held_instrument_ids
        )
        selected_exit = None
        if target_excluded or (close_available and held_outside):
            try:
                versions = resolve_registered_daily_held_exit_bindings(
                    ledger=self._ledger, scheduler=application._scheduler,
                    snapshot_store=self._snapshot_store, root_spec=application._spec,
                    reading=selected.reading, current_risk_policy=ordinary_policy,
                )
                if versions.held_context.account_context != selected:
                    raise LedgerError("MANUAL_ORDER_PREVIEW_STALE")
                selected_exit = manual_daily_scope_exit_binding(
                    versions, instrument_id=instrument_id, side=side,
                    close_available=close_available,
                )
                if selected_exit is not None:
                    self._manual_daily_scope_exit_session_receipt_current(selected_exit)
            except Exception as exc:
                code = getattr(exc, "code", None)
                if (allow_frozen_exit_resume and close_available
                        and code == "DAILY_HELD_EXIT_VERSION_UNBOUND"):
                    selected_exit = None
                else:
                    if type(code) is str:
                        raise LedgerError(code) from exc
                    raise LedgerError(
                        "DAILY_HELD_EXIT_VERSION_SELECTION_NOT_READY",
                    ) from exc
        if selected_exit is None and daily_exit_binding is not None:
            if not allow_frozen_exit_resume or not close_available:
                raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
            policy = self._manual_daily_scope_frozen_exit_resume_policy(
                application=application, selected=selected,
                binding=daily_exit_binding, current_risk_policy=ordinary_policy,
                policy_id=policy_id, calendar_id=calendar_id,
            )
        elif selected_exit is None:
            if policy_id != expected_policy or calendar_id != expected_calendar:
                raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
            policy = manual_daily_scope_execution_policy(
                self._ledger, selected, policy_id=policy_id, calendar_id=calendar_id,
            )
        elif (daily_exit_binding is None
                or getattr(daily_exit_binding, "binding_id", None)
                    != selected_exit.binding_id
                or getattr(daily_exit_binding, "policy", None) is None
                or canonical(daily_exit_binding.policy.manifest())
                    != canonical(selected_exit.policy.manifest())
                or policy_id != selected_exit.policy.policy_id
                or calendar_id != selected_exit.calendar_id):
            if not allow_frozen_exit_resume or not close_available:
                raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
            policy = self._manual_daily_scope_frozen_exit_resume_policy(
                application=application, selected=selected,
                binding=daily_exit_binding, current_risk_policy=ordinary_policy,
                policy_id=policy_id, calendar_id=calendar_id,
            )
        else:
            policy = manual_daily_scope_execution_policy(
                self._ledger, selected, policy_id=policy_id,
                calendar_id=calendar_id, held_exit_binding=selected_exit,
                current_risk_policy=ordinary_policy,
            )
        if (self._ledger.policies.get(policy_id) is not policy
                or state.get("policy_bindings", {}).get(policy_id) != canonical(policy.manifest())
                or tuple(self._ledger.calendars.get(calendar_id, ())) != days
                or state.get("calendar_bindings", {}).get(calendar_id) != list(days)):
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
        return selected, current_binding

    def _manual_daily_scope_validate(
        self, *, context, view, policy_id, calendar_id, preset_binding,
        bind_preset, expected_binding=None, expected_ledger_state=None,
        allow_book_change=False, allow_position_change_ids=(),
        instrument_id=None, side=None, daily_exit_binding=None,
        allow_frozen_exit_resume=False, manual_scope_fence=None,
    ):
        from aq_next.execution.coordinator import (
            manual_daily_scope_binding,
            manual_daily_scope_binding_status,
        )

        _raw, application, _resources, market = self._manual_daily_scope_owners()
        if (getattr(view, "account_context", None) is None
                or getattr(view, "owner", None) is not market
                or getattr(view, "application", None) is not application
                or getattr(view, "resources", None) is not application._runtime_qualification_resources
                or getattr(view, "purpose", None) != "MANUAL_NEW_ORDER"
                or getattr(view, "task", None) is not None):
            raise LedgerError("PAPER_DAILY_SCOPE_MANUAL_VIEW_INVALID")
        selected, current_binding = self._manual_daily_scope_preflight(
            context=context, policy_id=policy_id, calendar_id=calendar_id,
            preset_binding=preset_binding, bind_preset=bind_preset,
            expected_binding=expected_binding,
            expected_ledger_state=expected_ledger_state,
            allow_book_change=allow_book_change,
            allow_position_change_ids=allow_position_change_ids,
            instrument_id=instrument_id, side=side,
            daily_exit_binding=daily_exit_binding,
            allow_frozen_exit_resume=allow_frozen_exit_resume,
            manual_scope_fence=manual_scope_fence,
        )
        proof_scoped_book_change = False
        if manual_scope_fence is not None:
            from aq_next.daily_scope_source import _manual_pending_context_delta_matches

            proof_scoped_book_change = _manual_pending_context_delta_matches(
                context, selected, view=view, fence=manual_scope_fence,
            )
        view_binding = manual_daily_scope_binding(
            view.account_context, account_id=current_binding["account_id"],
        )
        mismatch = manual_daily_scope_binding_status(
            current_binding, view_binding,
            allow_book_change=allow_book_change or proof_scoped_book_change,
            allow_position_change_ids=allow_position_change_ids,
        )
        policy = selected.scope.policy
        if (mismatch is not None
                or getattr(view, "spec", None) is None
                or view.spec.policy is not policy
                or view.spec.calendar_id != calendar_id
                or tuple(view.read_symbols) != tuple(selected.read_symbols)):
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
        return selected, current_binding

    @contextmanager
    def _manual_daily_scope_source_scope(
        self, *, context, policy_id, calendar_id, preset_binding, bind_preset,
        expected_binding=None, expected_ledger_state=None,
        allow_book_change=False, allow_position_change_ids=(), command_key=None,
        expected_order=None, expected_ledger_version=None, receipt_record=None,
        preview_record=None, confirm_request=None,
        instrument_id=None, side=None, daily_exit_binding=None,
        allow_frozen_exit_resume=False,
    ):
        try:
            import aq_next.daily_scope_source as daily_scope_source
        except Exception as exc:
            raise LedgerError("PAPER_DAILY_MANUAL_SOURCE_VIEW_NOT_READY") from exc
        make_view = getattr(daily_scope_source, "daily_scope_manual_source_view", None)
        view_error_type = getattr(daily_scope_source, "DailyScopeSourceViewError", None)
        if not callable(make_view) or not isinstance(view_error_type, type):
            raise LedgerError("PAPER_DAILY_MANUAL_SOURCE_VIEW_NOT_READY")
        _raw, application, resources, market = self._manual_daily_scope_owners()
        self._manual_daily_scope_preflight(
            context=context, policy_id=policy_id, calendar_id=calendar_id,
            preset_binding=preset_binding, bind_preset=bind_preset,
            expected_binding=expected_binding,
            expected_ledger_state=expected_ledger_state,
            allow_book_change=allow_book_change,
            allow_position_change_ids=allow_position_change_ids,
            instrument_id=instrument_id, side=side,
            daily_exit_binding=daily_exit_binding,
            allow_frozen_exit_resume=allow_frozen_exit_resume,
        )
        try:
            source_view = make_view(
                owner=market, resources=resources, application=application,
                reading=getattr(context, "reading", None),
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str else "PAPER_DAILY_MANUAL_SOURCE_VIEW_NOT_READY",
            ) from exc
        completed = False
        handle = None
        try:
            with source_view as view:
                class _ScopeFence:
                    def __init__(fence):
                        fence.view = view
                        fence.context = view.account_context
                        fence.binding = None
                        fence.runtime = self
                        fence.application = application
                        fence.resources = resources
                        fence.profile_lease = application._profile_lease
                        fence.ledger = self._ledger
                        fence.expected_binding = expected_binding
                        fence.command_key = command_key
                        fence.expected_ledger_version = expected_ledger_version
                        fence.preview_record = preview_record
                        fence.receipt_record = receipt_record
                        fence.confirm_request = confirm_request
                        fence.pending_durability_observation = None
                        fence.pending_snapshot = None
                        fence.active = True

                    def assert_current(fence, *, final_manual_scope_fence=None):
                        if (final_manual_scope_fence is not None
                                and final_manual_scope_fence is not fence):
                            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
                        final_scope_check = final_manual_scope_fence is fence
                        fence.pending_durability_observation = None
                        fence.pending_snapshot = None
                        try:
                            view.assert_current(
                                _manual_scope_fence=fence if final_scope_check else None,
                            )
                            selected, current = self._manual_daily_scope_validate(
                                context=context, view=view, policy_id=policy_id,
                                calendar_id=calendar_id, preset_binding=preset_binding,
                                bind_preset=bind_preset,
                                expected_binding=expected_binding,
                                expected_ledger_state=expected_ledger_state,
                                allow_book_change=allow_book_change,
                                allow_position_change_ids=allow_position_change_ids,
                                instrument_id=instrument_id, side=side,
                                daily_exit_binding=daily_exit_binding,
                                allow_frozen_exit_resume=allow_frozen_exit_resume,
                                manual_scope_fence=fence if final_scope_check else None,
                            )
                        finally:
                            fence.pending_durability_observation = None
                            fence.pending_snapshot = None
                        fence.context = selected
                        fence.binding = current

                handle = _ScopeFence()
                try:
                    handle.assert_current()
                    from aq_next.daily_scope_source import require_daily_manual_source_rights

                    require_daily_manual_source_rights(market, purpose="DAILY_PAPER_FACTS")
                    # RAW responses also carry normalized research fields, and
                    # QFQ has its own static field contract. This is no model call.
                    require_daily_manual_source_rights(market, purpose="MODEL_QUALIFICATION")
                    if side == "BUY":
                        require_daily_manual_source_rights(market, purpose="DAILY_LISTING_FACTS")
                    yield handle
                    completed = True
                finally:
                    handle.active = False
        except Exception as exc:
            if (completed and isinstance(exc, view_error_type)
                    and getattr(exc, "code", None) == "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
                    and handle is not None and command_key
                    and self._manual_daily_scope_receipt_current(
                        command_key=command_key, context=context,
                        policy_id=policy_id, calendar_id=calendar_id,
                        preset_binding=preset_binding, bind_preset=bind_preset,
                        expected_binding=expected_binding or handle.binding,
                        allow_position_change_ids=allow_position_change_ids,
                        expected_order=expected_order,
                        expected_ledger_version=expected_ledger_version,
                        receipt_record=receipt_record,
                        daily_exit_binding=daily_exit_binding,
                        allow_frozen_exit_resume=allow_frozen_exit_resume,
                    )):
                return
            if isinstance(exc, LedgerError):
                raise
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str else "PAPER_DAILY_MANUAL_SOURCE_VIEW_NOT_CURRENT",
            ) from exc

    def _manual_daily_scope_receipt_current(
        self, *, command_key, context, policy_id, calendar_id,
        preset_binding, bind_preset, expected_binding,
        allow_position_change_ids=(), expected_order=None,
        expected_ledger_version=None, receipt_record=None,
        daily_exit_binding=None,
        allow_frozen_exit_resume=False,
    ):
        try:
            from aq_next.execution.coordinator import manual_daily_scope_binding_status

            raw, application, resources, market = self._manual_daily_scope_owners()
            if (type(receipt_record) is dict
                    and receipt_record.get("command_key") == command_key
                    and receipt_record.get("operation") in {"SUBMIT", "REPLACE"}):
                receipt = raw._manual_preview_replay_receipt(receipt_record)
                expected_ledger_version = receipt_record.get("ledger_version")
            elif type(expected_order) is dict:
                proof = raw.reconcile_manual_order(command_key)
                receipt = proof.get("receipt") if type(proof) is dict else None
                if (type(proof) is not dict
                        or canonical(proof.get("request")) != canonical(expected_order)
                        or proof.get("expected_version") != expected_ledger_version):
                    return False
            else:
                return False
            state = self._ledger.snapshot()
            if (type(receipt) is not dict
                    or type(receipt.get("version")) is not int
                    or receipt.get("timing_status") != "VERIFIED"
                    or type(expected_ledger_version) is not int
                    or receipt["version"] != expected_ledger_version + 1
                    or state.get("account_id") != receipt.get("account_id", state.get("account_id"))
                    or state.get("version") != receipt["version"]):
                return False
            import aq_next.daily_scope_source as daily_scope_source
            make_view = getattr(daily_scope_source, "daily_scope_manual_source_view", None)
            with make_view(
                owner=market, resources=resources, application=application,
                reading=getattr(context, "reading", None),
            ) as view:
                _selected, current = self._manual_daily_scope_validate(
                    context=context, view=view, policy_id=policy_id,
                    calendar_id=calendar_id, preset_binding=preset_binding,
                    bind_preset=bind_preset, expected_binding=expected_binding,
                    expected_ledger_state=state, allow_book_change=True,
                    allow_position_change_ids=allow_position_change_ids,
                    daily_exit_binding=daily_exit_binding,
                    allow_frozen_exit_resume=allow_frozen_exit_resume,
                )
                mismatch = manual_daily_scope_binding_status(
                    expected_binding, current, allow_book_change=True,
                    allow_position_change_ids=allow_position_change_ids,
                )
                return mismatch is None
        except Exception:
            return False

    def _manual_order_target_date(self, policy_id, calendar_id, *, reading=None):
        from aq_next.persistence.ledger import daily_open_capability
        reading = reading or self._ledger.clock()
        policy = self._ledger.policies.get(policy_id)
        if policy is not None and daily_open_capability(policy.manifest()) is not None:
            from aq_next.execution.daily_open_policy import daily_target_trading_day
            return daily_target_trading_day(
                trading_days=self._ledger.calendars.get(calendar_id, ()),
                knowledge_cutoff=reading.lower.isoformat(), decision_at=reading.upper.isoformat(),
            )
        return reading.lower.astimezone(SHANGHAI).date().isoformat()

    def _manual_order_committed_replay(
        self, *, command_key, caller_input, require_existing_plan=False,
    ):
        replay = self._confirmed_commands.get(command_key)
        if replay is None and not require_existing_plan:
            return None
        try:
            plans = self._coordinator.manual_order_plans(command_key=command_key)
            matching = [
                plan for plan in plans
                if type(plan) is dict and plan.get("command_key") == command_key
            ]
        except Exception as exc:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN",
                "the original manual order plan could not be verified",
            ) from exc
        if not matching and replay is None:
            return None
        if len(matching) != 1:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN",
                "the original manual order plan is missing or ambiguous",
            )
        plan = matching[0]
        durable_request = plan.get("request")
        if type(durable_request) is not dict:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN",
                "the original manual order request is unavailable",
            )
        caller_projection = {
            key: value for key, value in durable_request.items()
            if key not in {"target_date", "policy_id", "calendar_id"}
        }
        if caller_projection != caller_input:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_REPLAY_CONFLICT",
                "manual order key cannot be replayed with changed input",
            )
        request_hash = _fingerprint(durable_request)
        if replay is not None and (
            type(replay) is not tuple or len(replay) != 2
            or replay[0] != request_hash or type(replay[1]) is not dict
        ):
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN",
                "the in-memory receipt does not match the original plan",
            )
        try:
            proof = self._coordinator.reconcile_manual_order(command_key)
        except Exception as exc:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN",
                "the original financial receipt could not be verified",
            ) from exc
        receipt = proof.get("receipt") if type(proof) is dict else None
        expected_version = plan.get("expected_version")
        if (
            type(proof) is not dict
            or proof.get("request") != durable_request
            or proof.get("expected_version") != expected_version
            or type(expected_version) is not int
            or type(receipt) is not dict
            or receipt.get("state") != "ACCEPTED"
            or receipt.get("version") != expected_version + 1
            or (replay is not None and replay[1] != receipt)
        ):
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN",
                "the original receipt does not match its committed plan",
            )
        if self._session_store is not None and replay is None:
            # A restored confirmed map can represent a receipt already folded
            # into a later Session's initial ledger state.  Only reconstruct a
            # missing map from a current Session control row.
            try:
                session_receipt = self._session_store.load_control_receipt(
                    action="MANUAL_ORDER", control_key=command_key,
                )
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "MANUAL_ORDER_RESULT_UNKNOWN",
                    "the original Session receipt could not be verified",
                ) from exc
            if session_receipt != receipt:
                raise ApplicationRuntimeError(
                    "MANUAL_ORDER_RESULT_UNKNOWN",
                    "the original committed receipt has no matching Session record",
                )
        self._confirmed_commands[command_key] = (request_hash, receipt)
        return receipt

    @staticmethod
    def _manual_order_caller_input(
        *, command_key, instrument_id, side, quantity, limit_price, phase_id,
    ):
        caller_input = {
            "command_key": command_key,
            "instrument_id": instrument_id,
            "side": side,
            "quantity": quantity,
            "limit_price": limit_price,
        }
        if phase_id is not None:
            caller_input["phase_id"] = phase_id
        if limit_price is None:
            caller_input["pricing_mode"] = "PAPER_OBSERVED_PROTECTIVE_LIMIT@1"
        return caller_input

    @_paper_operation
    def replay_manual_order(
        self, *, command_key, instrument_id, side, quantity,
        limit_price=None, phase_id=None,
    ):
        """Read only an exact committed manual receipt before present-day gates."""
        if not isinstance(command_key, str) or not command_key:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_COMMAND_KEY_INVALID", "command_key is required",
            )
        if not isinstance(instrument_id, str) or not instrument_id:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_INSTRUMENT_INVALID", "instrument_id is required",
            )
        if side not in {"BUY", "SELL"}:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_SIDE_INVALID", "side must be BUY or SELL",
            )
        if type(quantity) is not int or quantity <= 0:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_QUANTITY_INVALID",
                "quantity must be a positive integer",
            )
        if limit_price is None or (
            isinstance(limit_price, str) and not limit_price.strip()
        ):
            normalized_price = None
        elif isinstance(limit_price, str):
            normalized_price = limit_price
        else:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PRICE_INVALID",
                "limit_price must be a string, null, or omitted",
            )
        if phase_id == "CONTINUOUS":
            phase_id = None
        if phase_id is not None and phase_id not in {
            "OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH",
        }:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PHASE_INVALID", "phase_id is not supported",
            )
        receipt = self._manual_order_committed_replay(
            command_key=command_key,
            caller_input=self._manual_order_caller_input(
                command_key=command_key, instrument_id=instrument_id,
                side=side, quantity=quantity, limit_price=normalized_price,
                phase_id=phase_id,
            ),
            require_existing_plan=True,
        )
        if receipt is not None:
            self._assert_runtime_active(repair_key="manual-order:" + command_key)
        return receipt

    @_paper_operation
    def preview_manual_order(
        self, *, request, policy_id: str, calendar_id: str, cancellation_owner=None,
        preset_binding=None, bind_preset=False, daily_scope_context=None,
        daily_exit_binding=None, preview_recheck=None,
    ) -> dict:
        """Request an owner-issued frozen order preview; this method never estimates impact."""
        body = self._manual_preview_request(request)
        if body["operation"] == "CLOSE_AVAILABLE":
            return self.preview_close_available(
                request=body, policy_id=policy_id, calendar_id=calendar_id,
                preset_binding=preset_binding, bind_preset=bind_preset,
                daily_scope_context=daily_scope_context,
                daily_exit_binding=daily_exit_binding,
            )
        if self.read_close_available_preview(command_key=body["command_key"]) is not None:
            raise ApplicationRuntimeError("MANUAL_ORDER_PREVIEW_COMMAND_CONFLICT", "command key belongs to a close preview")
        command_key = body["command_key"]
        self._assert_runtime_active(repair_key="manual-preview:" + command_key)
        state = self._ledger.snapshot()
        operation = body["operation"]
        if (body["account_id"] != state.get("account_id")
                or body["expected_ledger_version"] != state.get("version")):
            return self._manual_preview_refusal(
                "STALE", "MANUAL_ORDER_PREVIEW_STALE", operation=operation,
            )
        owner_call = self._manual_preview_owner_method("preview_manual_order")
        if not callable(owner_call):
            return self._manual_preview_refusal(
                "NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY", operation=operation,
            )
        if state.get("origin") != "PAPER_DEFAULT":
            return self._manual_preview_refusal(
                "NOT_READY", "PAPER_DEFAULT_ACCOUNT_REQUIRED", operation=operation,
            )
        try:
            reading = self._ledger.clock()
            scoped_instrument_id = body.get("instrument_id")
            scoped_side = body.get("side")
            if operation == "REPLACE":
                old_order = state.get("orders", {}).get(body.get("order_id"))
                old_terms = old_order.get("terms") if type(old_order) is dict else None
                if type(old_terms) is not dict:
                    raise LedgerError("ORDER_NOT_PENDING")
                scoped_instrument_id = old_terms.get("instrument_id")
                scoped_side = old_terms.get("side")
            call = dict(
                request=body,
                account_id=state["account_id"],
                expected_ledger_version=state["version"],
                target_date=self._manual_order_target_date(policy_id, calendar_id, reading=reading),
                policy_id=policy_id,
                calendar_id=calendar_id,
                cancellation_owner=cancellation_owner,
                preset_binding=preset_binding,
                bind_preset=bind_preset,
                **({"preview_recheck": preview_recheck}
                   if callable(preview_recheck) else {}),
            )
            if daily_scope_context is not None and operation != "CANCEL":
                with self._manual_daily_scope_source_scope(
                    context=daily_scope_context, policy_id=policy_id,
                    calendar_id=calendar_id, preset_binding=preset_binding,
                    bind_preset=bind_preset,
                    instrument_id=scoped_instrument_id, side=scoped_side,
                    daily_exit_binding=daily_exit_binding,
                ) as scope_handle:
                    result = owner_call(
                        **call, daily_scope_context=scope_handle.context,
                        daily_exit_binding=daily_exit_binding,
                    )
            else:
                result = owner_call(**call)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                code = "MANUAL_ORDER_PREVIEW_OWNER_FAILED"
            raise ApplicationRuntimeError(code, "manual preview owner refused the request") from exc
        if not isinstance(result, Mapping):
            return self._manual_preview_refusal(
                "UNKNOWN", "MANUAL_ORDER_PREVIEW_OWNER_RESPONSE_INVALID", operation=operation,
            )
        dto = dict(result)
        statuses = {"PREVIEW_READY", "NOT_READY", "STALE", "EXPIRED", "INVALIDATED", "REJECTED", "UNKNOWN"}
        if (dto.get("schema") != "AQN-PAPER-MANUAL-ORDER-PREVIEW/1"
                or dto.get("status") not in statuses):
            return self._manual_preview_refusal(
                "UNKNOWN", "MANUAL_ORDER_PREVIEW_OWNER_RESPONSE_INVALID", operation=operation,
            )
        if dto["status"] == "PREVIEW_READY":
            required = {
                "preview_id", "preview_digest", "account_id", "ledger_version",
                "operation", "original_terms", "proposed_terms", "impact",
                "evidence", "expires_at", "confirmable",
            }
            latest = self._ledger.snapshot()
            if (not required.issubset(dto)
                    or dto.get("account_id") != state["account_id"]
                    or dto.get("ledger_version") != state["version"]
                    or dto.get("operation") != operation
                    or dto.get("confirmable") is not True
                    or type(dto.get("preview_id")) is not str or not dto["preview_id"]
                    or type(dto.get("preview_digest")) is not str or not dto["preview_digest"]
                    or not isinstance(dto.get("impact"), Mapping)
                    or not isinstance(dto.get("evidence"), Mapping)
                    or latest.get("version") != state.get("version")):
                return self._manual_preview_refusal(
                    "STALE", "MANUAL_ORDER_PREVIEW_STALE", operation=operation,
                )
        elif dto.get("confirmable") is True or dto.get("operation_receipt") is not None:
            return self._manual_preview_refusal(
                "UNKNOWN", "MANUAL_ORDER_PREVIEW_OWNER_RESPONSE_INVALID", operation=operation,
            )
        return dto

    @_paper_operation
    def list_manual_order_confirmations(self, *, expected_account_id, cursor=None, limit=20, include_saved_previews=False) -> dict:
        """Discover persisted confirmation identities under the original Session."""
        from contextlib import closing
        store = self._session_store
        raw = getattr(self._coordinator, "_coordinator", self._coordinator)
        if (store is None or not isinstance(self._session_metadata, Mapping)
                or not isinstance(raw, PaperCoordinator) or raw.ledger is not self._ledger):
            raise ApplicationRuntimeError("MANUAL_ORDER_CONFIRMATION_SESSION_REQUIRED", "original Session is required")
        if type(expected_account_id) is not str or expected_account_id != self._session_metadata.get("account_id"):
            raise ApplicationRuntimeError("MANUAL_ORDER_CONFIRMATION_ACCOUNT_MISMATCH", "directory belongs to another account")
        with store._record_lock, store._profile_lease.sqlite_connection_scope(), closing(store._connect()) as db:
            db.execute("BEGIN")
            meta = store._close_plan_page_metadata(db)
            if (canonical(meta) != canonical(self._session_metadata)
                    or meta["account_id"] != expected_account_id
                    or raw.jobs_path != store.profile_dir / meta["jobs_file"]
                    or raw.profile_lease is not store._profile_lease):
                raise ApplicationRuntimeError("MANUAL_ORDER_CONFIRMATION_SESSION_MISMATCH", "original directory binding changed")
            head = db.execute("SELECT seq,key,kind,body,binding_hash,previous,digest FROM handle_events ORDER BY seq DESC LIMIT 1").fetchone()
            if head is None:
                session_head = (0, "GENESIS")
                if db.execute("SELECT key FROM handles LIMIT 1").fetchone() is not None:
                    raise ApplicationRuntimeError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE", "original Session head is incomplete")
            else:
                store._close_plan_page_event(head, expected_sequence=head[0], expected_digest=head[6])
                session_head = (head[0], head[6])
            try:
                return raw.list_manual_order_confirmations(session_metadata=meta, session_head=session_head,
                                                          cursor=cursor, limit=limit, include_saved_previews=include_saved_previews)
            except LedgerError as exc:
                code = getattr(exc, "code", "MANUAL_ORDER_CONFIRMATION_DIRECTORY_UNKNOWN")
                raise ApplicationRuntimeError(code, "confirmation directory is unavailable") from exc

    @_paper_operation
    def read_manual_order_confirmation(self, *, request) -> dict:
        """Read durable confirmation proof without readiness repair or trading."""
        body = self._manual_preview_request(request, confirm=True)
        raw = getattr(self._coordinator, "_coordinator", self._coordinator)
        if not isinstance(raw, PaperCoordinator) or raw.ledger is not self._ledger:
            raise ApplicationRuntimeError("MANUAL_ORDER_PREVIEW_OWNER_UNAVAILABLE", "original Coordinator is unavailable")
        if self._ledger.snapshot().get("account_id") != body["expected_account_id"]:
            raise ApplicationRuntimeError("MANUAL_ORDER_CONFIRMATION_ACCOUNT_MISMATCH", "confirmation belongs to another account")
        try:
            from aq_next.execution.close_available_preview import read_record
            close_record = read_record(self, body["command_key"])
            if close_record is not None:
                if raw._manual_preview_record(body["command_key"]) is not None:
                    return raw._manual_confirmation_lookup(body, code="MANUAL_ORDER_PREVIEW_COMMAND_CONFLICT")
                return self._read_close_available_confirmation(body, close_record, raw)
            return raw.read_manual_order_confirmation(request=body)
        except LedgerError as exc:
            code = getattr(exc, "code", str(exc))
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
                code = "MANUAL_ORDER_CONFIRMATION_UNKNOWN"
            return raw._manual_confirmation_lookup(body, code=code)

    def _read_close_available_confirmation(self, body, record, raw):
        """Bind the original aggregate to every exact existing child receipt."""
        from aq_next.execution.close_available import flatten_children, read_exact_manual_proof
        unknown = lambda code: raw._manual_confirmation_lookup(body, code=code)
        preview = record["response"]
        if (preview.get("status") != "PREVIEW_READY"
                or preview.get("preview_id") != body["preview_id"]
                or preview.get("preview_digest") != body["preview_digest"]
                or preview.get("account_id") != body["expected_account_id"]
                or preview.get("ledger_version") != body["expected_ledger_version"]):
            return unknown("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
        confirmation = raw._existing_plan("close-available-confirm:" + body["command_key"], body)
        if confirmation is None or self._session_store is None:
            return unknown("MANUAL_ORDER_CONFIRMATION_UNKNOWN")
        expected = {
            "schema": "AQN-CLOSE-AVAILABLE-CONFIRM-PLAN/1", "command_key": body["command_key"],
            "preview_plan_digest": hashlib.sha256(canonical(record).encode()).hexdigest(),
            "preview_id": body["preview_id"], "preview_digest": body["preview_digest"],
        }
        plan = self._session_store.load_close_available_plan(body["command_key"])
        if (canonical(confirmation) != canonical(expected) or plan is None
                or canonical(plan) != canonical(record.get("plan"))
                or plan.get("account_id") != body["expected_account_id"]):
            return unknown("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
        children = tuple(flatten_children(plan))
        if not children:
            return unknown("MANUAL_ORDER_CONFIRMATION_UNKNOWN")
        receipts = {}
        for child in children:
            try:
                proof = read_exact_manual_proof(raw, child, plan)
            except Exception:
                return unknown("CLOSE_AVAILABLE_RESULT_UNKNOWN")
            if proof is None:
                return unknown("MANUAL_ORDER_CONFIRMATION_UNKNOWN")
            receipts[child["command_key"]] = dict(proof["receipt"])
        failures = {}
        aggregate = self._project_close_available_result(plan, receipts, failures)
        if failures:
            return unknown("CLOSE_AVAILABLE_RESULT_UNKNOWN")
        result = {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM/1", "operation": "CLOSE_AVAILABLE",
            "status": aggregate["status"], "preview_id": body["preview_id"],
            "account_id": body["expected_account_id"], "ledger_version": aggregate["ledger_version"],
            "operation_receipt": {**aggregate, "read_only": True},
            "retry_same_confirmation": False, "requires_new_preview": False,
        }
        return raw._manual_confirmation_lookup(body, result=result)

    @_paper_operation
    def confirm_manual_order_preview(
        self, *, request, cancellation_owner=None, preset_binding=None,
        bind_preset=False, daily_scope_context=None, daily_exit_binding=None,
    ) -> dict:
        """Confirm only an exact owner-issued preview, through the original Coordinator."""
        body = self._manual_preview_request(request, confirm=True)
        if self.read_close_available_preview(command_key=body["command_key"]) is not None:
            return self.confirm_close_available_preview(
                request=body, preset_binding=preset_binding, bind_preset=bind_preset,
                daily_scope_context=daily_scope_context,
                daily_exit_binding=daily_exit_binding,
            )
        command_key = body["command_key"]
        self._assert_runtime_active(repair_key=(
            "manual-order:" + command_key,
            "control:CANCEL_ORDER:" + command_key,
            "control:REPLACE_ORDER:" + command_key,
        ))
        state_before = self._ledger.snapshot()
        if body["expected_account_id"] != state_before.get("account_id"):
            return {
                "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM/1",
                "status": "STALE",
                "error_code": "MANUAL_ORDER_PREVIEW_STALE",
                "preview_id": body["preview_id"],
                "account_id": state_before.get("account_id"),
                "ledger_version": state_before.get("version"),
                "operation": None,
                "operation_receipt": None,
            }
        owner_call = self._manual_preview_owner_method("confirm_manual_order_preview")
        if not callable(owner_call):
            return {
                "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM/1",
                "status": "NOT_READY",
                "error_code": "MANUAL_ORDER_PREVIEW_NOT_READY",
                "reason": "COORDINATOR_OWNER_NOT_IMPLEMENTED",
                "preview_id": body["preview_id"],
                "account_id": state_before.get("account_id"),
                "ledger_version": state_before.get("version"),
                "operation": None,
                "operation_receipt": None,
            }
        try:
            active_scope = {}

            @contextmanager
            def daily_scope_scope(context, preview_record, confirm_record=None):
                operation_request = preview_record.get("operation_request")
                operation = preview_record.get("operation")
                order_terms = (
                    operation_request.get("terms")
                    if type(operation_request) is dict else None
                )
                instrument_id = (
                    operation_request.get("instrument_id")
                    if type(operation_request) is dict else None
                )
                side = operation_request.get("side") if type(operation_request) is dict else None
                if type(order_terms) is dict:
                    instrument_id = order_terms.get("instrument_id")
                    side = order_terms.get("side")
                manager = self._manual_daily_scope_source_scope(
                    context=context,
                    policy_id=preview_record.get("policy_id"),
                    calendar_id=preview_record.get("calendar_id"),
                    preset_binding=preset_binding,
                    bind_preset=bind_preset,
                    expected_binding=preview_record.get("daily_scope_binding"),
                    command_key=command_key,
                    expected_ledger_version=preview_record.get("ledger_version"),
                    allow_position_change_ids=(instrument_id,) if instrument_id else (),
                    receipt_record=confirm_record,
                    preview_record=preview_record, confirm_request=body,
                    instrument_id=instrument_id, side=side,
                    daily_exit_binding=daily_exit_binding,
                )
                with manager as scope_handle:
                    active_scope["handle"] = scope_handle
                    try:
                        yield scope_handle
                    finally:
                        active_scope.pop("handle", None)

            def final_manual_scope_guard():
                if self._session_store is not None:
                    self._session_store.assert_lease_owner()
                scope_handle = active_scope.get("handle")
                if scope_handle is None:
                    return
                # The first commit already checked this source view. Its
                # durability observation is only a trusted-clock receipt; the
                # pending book is not a new source decision.
                pending_keys = self._ledger.snapshot().get("timing_pending")
                manual_key = "manual-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()
                if type(pending_keys) is list and (
                    command_key in pending_keys or manual_key in pending_keys
                ):
                    return
                scope_handle.assert_current(final_manual_scope_fence=scope_handle)

            if isinstance(self._coordinator, _LeaseFencedCoordinator):
                result = self._coordinator.confirm_manual_order_preview(
                    request=body,
                    cancellation_owner=cancellation_owner,
                    preset_binding=preset_binding,
                    bind_preset=bind_preset,
                    daily_exit_binding=daily_exit_binding,
                    precommit_guard=final_manual_scope_guard,
                    **({
                        "daily_scope_context": daily_scope_context,
                        "daily_scope_scope": daily_scope_scope,
                    } if daily_scope_context is not None else {}),
                )
            else:
                result = owner_call(
                    request=body,
                    cancellation_owner=cancellation_owner,
                    preset_binding=preset_binding,
                    bind_preset=bind_preset,
                    daily_exit_binding=daily_exit_binding,
                    admission_commit_guard=None,
                    **({
                        "daily_scope_context": daily_scope_context,
                        "daily_scope_scope": daily_scope_scope,
                    } if daily_scope_context is not None else {}),
                )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                code = "MANUAL_ORDER_PREVIEW_CONFIRM_FAILED"
            raise ApplicationRuntimeError(code, "manual preview confirmation failed") from exc
        if not isinstance(result, Mapping):
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN", "confirmation owner returned no typed result",
            )
        dto = dict(result)
        confirm_statuses = {
            "ACCEPTED", "CANCELLED", "REPLACED", "REJECTED", "STALE",
            "EXPIRED", "INVALIDATED", "NOT_READY", "UNKNOWN",
        }
        if (dto.get("schema") != "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
                or dto.get("status") not in confirm_statuses
                or dto.get("preview_id") != body["preview_id"]):
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN", "confirmation owner returned an invalid DTO",
            )
        operation = dto.get("operation")
        operation_actions = {
            "SUBMIT": ("ACCEPTED", "MANUAL_ORDER"),
            "CANCEL": ("CANCELLED", "CANCEL_ORDER"),
            "REPLACE": ("REPLACED", "REPLACE_ORDER"),
        }
        if dto["status"] not in {"ACCEPTED", "CANCELLED", "REPLACED"}:
            # A refusal must leave the persisted ledger alone.  ``snapshot()``
            # is a *derived* view: ``available_cash``, ``timing_pending`` and the
            # ``TIMING_UNVERIFIED`` order projection change whenever any other
            # command finishes its durability observation, so comparing whole
            # snapshots reported "refused but changed the ledger" for unrelated
            # concurrent activity.  Compare the time-stable persisted subset
            # (``anchor_state``) instead -- the same view the session anchor hashes.
            if dto.get("operation_receipt") is not None:
                raise ApplicationRuntimeError(
                    "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN",
                    "a refused confirmation returned a receipt",
                )
            state_after = self._ledger.snapshot()
            if _anchor_digest(state_after) != _anchor_digest(state_before):
                raise ApplicationRuntimeError(
                    "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN",
                    "a refused confirmation changed Ledger state",
                )
            return dto
        expected = operation_actions.get(operation)
        receipt = dto.get("operation_receipt")
        if (expected is None or dto.get("status") != expected[0]
                or type(receipt) is not dict
                or type(receipt.get("version")) is not int
                or dto.get("ledger_version") != receipt.get("version")
                or dto.get("account_id") != state_before.get("account_id")):
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN", "accepted confirmation receipt is invalid",
            )
        state_after = self._ledger.snapshot()
        prior = self._confirmed_commands.get(command_key)
        replay = prior is not None and prior[1] == receipt
        if not replay and state_after.get("version") != receipt["version"]:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN", "confirmed receipt is not the current Ledger mutation",
            )
        if prior is not None and prior[1] != receipt:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT", "command key already names another financial receipt",
            )
        request_hash = _fingerprint({"action": "MANUAL_ORDER_PREVIEW_CONFIRM", "request": body})
        if not replay and self._session_store is not None:
            try:
                self._session_store.record_control(
                    action=expected[1],
                    control_key=command_key,
                    receipt=receipt,
                    ledger_state=state_after,
                )
                self._session_store.clear_provisional_ledger_anchor()
                self._anchored_ledger_version = state_after["version"]
                self._anchored_ledger_state_hash = _anchor_digest(state_after)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "MANUAL_ORDER_RESULT_UNKNOWN", "order may be durable but its session handle was not persisted",
                ) from exc
        self._confirmed_commands[command_key] = (request_hash, receipt)
        return dto

    @_paper_operation
    def submit_manual_order(
        self,
        *,
        command_key: str,
        instrument_id: str,
        side: str,
        quantity: int,
        limit_price: str | None = None,
        phase_id: str | None = None,
        policy_id: str,
        calendar_id: str,
        preset_binding=None,
        bind_preset=False,
        daily_scope_context=None,
        daily_exit_binding=None,
        _acceptance_guard=None,
        _acceptance_scope=None,
    ) -> dict:
        """Submit a user Paper order; fills still require qualified event evidence."""
        if not isinstance(command_key, str) or not command_key:
            raise ApplicationRuntimeError("MANUAL_ORDER_COMMAND_KEY_INVALID", "command_key is required")
        self._assert_runtime_active(repair_key="manual-order:" + command_key)
        state = self._ledger.snapshot()
        if not isinstance(instrument_id, str) or not instrument_id:
            raise ApplicationRuntimeError("MANUAL_ORDER_INSTRUMENT_INVALID", "instrument_id is required")
        if side not in {"BUY", "SELL"}:
            raise ApplicationRuntimeError("MANUAL_ORDER_SIDE_INVALID", "side must be BUY or SELL")
        if type(quantity) is not int or quantity <= 0:
            raise ApplicationRuntimeError("MANUAL_ORDER_QUANTITY_INVALID", "quantity must be a positive integer")
        if limit_price is None or (
            isinstance(limit_price, str) and not limit_price.strip()
        ):
            normalized_price = None
        elif isinstance(limit_price, str):
            normalized_price = limit_price
        else:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_PRICE_INVALID",
                "limit_price must be a string, null, or omitted",
            )
        if phase_id == "CONTINUOUS":
            phase_id = None
        if phase_id is not None and phase_id not in {
            "OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH",
        }:
            raise ApplicationRuntimeError("MANUAL_ORDER_PHASE_INVALID", "phase_id is not supported")
        caller_input = self._manual_order_caller_input(
            command_key=command_key, instrument_id=instrument_id, side=side,
            quantity=quantity, limit_price=normalized_price, phase_id=phase_id,
        )
        replay = self._manual_order_committed_replay(
            command_key=command_key, caller_input=caller_input,
            require_existing_plan=daily_scope_context is not None,
        )
        if replay is not None:
            return replay
        if state["origin"] != "PAPER_DEFAULT":
            raise ApplicationRuntimeError(
                "PAPER_DEFAULT_ACCOUNT_REQUIRED",
                "manual orders require a Paper default account",
            )
        if (not isinstance(policy_id, str) or not policy_id
                or not isinstance(calendar_id, str) or not calendar_id):
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_BINDING_INVALID",
                "policy and calendar bindings are required",
            )
        if daily_scope_context is not None and bind_preset is not True:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_BINDING_INVALID",
                "daily manual orders require the original preset binding",
            )
        if daily_scope_context is not None and (
            self._session_store is None
            or not isinstance(self._coordinator, _LeaseFencedCoordinator)
        ):
            raise ApplicationRuntimeError(
                "PAPER_DAILY_SCOPE_MANUAL_SESSION_REQUIRED",
                "daily manual orders require the original Session fence",
            )
        try:
            def coordinator_request(target_date):
                request = dict(
                    command_key=command_key,
                    instrument_id=instrument_id,
                    side=side,
                    quantity=quantity,
                    limit_price=normalized_price,
                    target_date=target_date,
                    policy_id=policy_id,
                    calendar_id=calendar_id,
                )
                if phase_id is not None:
                    request["phase_id"] = phase_id
                original = dict(request)
                if normalized_price is None:
                    original["pricing_mode"] = "PAPER_OBSERVED_PROTECTIVE_LIMIT@1"
                return request, original

            def commit_manual(request, *, scope_handle=None):
                if isinstance(self._coordinator, _LeaseFencedCoordinator):
                    def final_manual_guard():
                        self._session_store.assert_lease_owner()
                        if _acceptance_guard is not None:
                            _acceptance_guard()
                        if scope_handle is not None:
                            scope_handle.assert_current()

                    return self._coordinator.submit_manual_order(
                        **request,
                        precommit_guard=final_manual_guard,
                        extra_admission_scope=_acceptance_scope,
                    )
                if _acceptance_guard is not None or _acceptance_scope is not None:
                    raise ApplicationRuntimeError(
                        "CLOSE_AVAILABLE_SESSION_REQUIRED",
                        "batch acceptance needs the original Session fence",
                    )
                return self._coordinator.submit_manual_order(**request)

            if daily_scope_context is not None:
                target_date = self._manual_order_target_date(
                    policy_id, calendar_id,
                    reading=daily_scope_context.reading,
                )
                request, original = coordinator_request(target_date)
                expected_version = self._ledger.snapshot().get("version")
                with self._manual_daily_scope_source_scope(
                    context=daily_scope_context,
                    policy_id=policy_id,
                    calendar_id=calendar_id,
                    preset_binding=preset_binding,
                    bind_preset=bind_preset,
                    command_key=command_key,
                    expected_order=original,
                    expected_ledger_version=expected_version,
                    instrument_id=instrument_id,
                    side=side,
                    daily_exit_binding=daily_exit_binding,
                ) as scope_handle:
                    receipt = commit_manual(request, scope_handle=scope_handle)
            else:
                target_date = self._manual_order_target_date(policy_id, calendar_id)
                request, original = coordinator_request(target_date)
                receipt = commit_manual(request)
            request_hash = _fingerprint(original)
        except Exception as exc:
            if isinstance(exc, ApplicationRuntimeError):
                raise
            code = getattr(exc, "code", None)
            if (daily_scope_context is not None and type(code) is str
                    and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code)):
                raise ApplicationRuntimeError(
                    code, "daily manual order scope refused the request",
                ) from exc
            raise ApplicationRuntimeError("MANUAL_ORDER_REJECTED", str(getattr(exc, "args", [exc])[0])) from exc
        ledger_state = self._ledger.snapshot()
        if type(receipt.get("version")) is not int or ledger_state["version"] != receipt["version"]:
            raise ApplicationRuntimeError(
                "MANUAL_ORDER_RESULT_UNKNOWN", "Paper order may be durable but its ledger version was not anchored"
            )
        if self._session_store is not None:
            try:
                self._session_store.record_control(
                    action="MANUAL_ORDER",
                    control_key=command_key,
                    receipt=receipt,
                    ledger_state=ledger_state,
                )
                self._session_store.clear_provisional_ledger_anchor()
                self._confirmed_commands[command_key] = (request_hash, receipt)
                self._anchored_ledger_version = ledger_state["version"]
                self._anchored_ledger_state_hash = _anchor_digest(ledger_state)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "MANUAL_ORDER_RESULT_UNKNOWN", "Paper order may be durable but its session handle was not persisted"
                ) from exc
        else:
            self._confirmed_commands[command_key] = (request_hash, receipt)
        return receipt

    @_paper_operation
    def expire_unfilled(self, command_key: str, order_id: str) -> dict:
        """Close one explicitly deadline-enabled Paper order through runtime."""
        self._assert_runtime_active(repair_key="expiration:" + command_key)
        if not isinstance(command_key, str) or not command_key:
            raise ApplicationRuntimeError(
                "EXPIRATION_COMMAND_KEY_INVALID", "command_key is required"
            )
        if not isinstance(order_id, str) or not order_id:
            raise ApplicationRuntimeError("EXPIRATION_ORDER_ID_INVALID", "order_id is required")
        request_hash = _fingerprint(
            {"action": "EXPIRE_UNFILLED", "order_id": order_id}
        )
        replay = self._confirmed_commands.get(command_key)
        if replay is not None:
            if replay[0] != request_hash:
                raise ApplicationRuntimeError(
                    "EXPIRATION_REPLAY_CONFLICT",
                    "expiration key cannot be replayed with changed input",
                )
            return replay[1]
        receipt = self._coordinator.expire_unfilled(command_key, order_id)
        ledger_state = self._ledger.snapshot()
        if type(receipt.get("version")) is not int or ledger_state["version"] != receipt["version"]:
            raise ApplicationRuntimeError(
                "EXPIRATION_RESULT_UNKNOWN",
                "ledger advanced before expiration could be anchored",
            )
        if self._session_store is not None:
            try:
                self._session_store.record_expiration(
                    command_key=command_key,
                    order_id=order_id,
                    receipt=receipt,
                    ledger_state=ledger_state,
                )
                self._session_store.clear_provisional_ledger_anchor()
                self._confirmed_commands[command_key] = (request_hash, receipt)
                self._anchored_ledger_version = ledger_state["version"]
                self._anchored_ledger_state_hash = _anchor_digest(ledger_state)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "EXPIRATION_RESULT_UNKNOWN",
                    "expiration may be durable but its session handle was not persisted",
                ) from exc
        return receipt

    @_paper_operation
    def read_close_available_preview(self, *, command_key: str) -> dict | None:
        """Read the original frozen aggregate for routing or exact UI recovery."""
        from aq_next.execution.close_available_preview import read_record
        record = read_record(self, command_key)
        return None if record is None else json.loads(canonical(record["response"]))

    @_paper_operation
    def preview_close_available(
        self, *, request, policy_id: str, calendar_id: str,
        preset_binding=None, bind_preset=False, daily_scope_context=None,
        daily_exit_binding=None,
    ) -> dict:
        from aq_next.execution.close_available_preview import preview
        body = self._manual_preview_request(request)
        if body["operation"] != "CLOSE_AVAILABLE":
            raise ApplicationRuntimeError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID", "close preview requires CLOSE_AVAILABLE")
        self._assert_runtime_active(repair_key="close-available-preview:" + body["command_key"])
        raw = getattr(self._coordinator, "_coordinator", self._coordinator)
        if raw._manual_preview_record(body["command_key"]) is not None:
            raise ApplicationRuntimeError("MANUAL_ORDER_PREVIEW_COMMAND_CONFLICT", "command key belongs to a manual preview")
        if self._session_store is None:
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_SESSION_REQUIRED", "close preview requires the original Session")
        if daily_scope_context is None:
            return preview(
                self, request=body, policy_id=policy_id, calendar_id=calendar_id,
                preset_binding=preset_binding, bind_preset=bind_preset,
            )
        with self._manual_daily_scope_source_scope(
            context=daily_scope_context, policy_id=policy_id,
            calendar_id=calendar_id, preset_binding=preset_binding,
            bind_preset=bind_preset,
            daily_exit_binding=daily_exit_binding,
        ) as scope_handle:
            return preview(
                self, request=body, policy_id=policy_id, calendar_id=calendar_id,
                preset_binding=preset_binding, bind_preset=bind_preset,
                daily_scope_context=scope_handle.context,
                daily_exit_binding=daily_exit_binding,
            )

    @_paper_operation
    def confirm_close_available_preview(
        self, *, request, preset_binding=None, bind_preset=False,
        daily_scope_context=None, daily_exit_binding=None,
    ) -> dict:
        from aq_next.execution.close_available_preview import prepare_confirmation
        body = self._manual_preview_request(request, confirm=True)
        self.prepare_close_available_replay(command_key=body["command_key"])
        raw = getattr(self._coordinator, "_coordinator", self._coordinator)
        if raw._manual_preview_record(body["command_key"]) is not None:
            raise ApplicationRuntimeError("MANUAL_ORDER_PREVIEW_COMMAND_CONFLICT", "command key belongs to a manual preview")
        from aq_next.execution.close_available_preview import read_record
        saved_close_plan = self._session_store.load_close_available_plan(body["command_key"])
        record = read_record(self, body["command_key"])
        if saved_close_plan is not None and record is not None:
            frozen_exit_id = record.get("bindings", {}).get("daily_exit_binding_id")
            if (type(frozen_exit_id) is str
                    and getattr(daily_exit_binding, "binding_id", None) != frozen_exit_id):
                from aq_next.daily_scope_exit_archive import read_daily_held_exit_binding

                try:
                    daily_exit_binding = read_daily_held_exit_binding(
                        self._snapshot_store, frozen_exit_id,
                        expected_account_id=body["expected_account_id"],
                        expected_configuration_digest=(
                            self._daily_research_spec.account_configuration_digest
                            if self._daily_research_spec is not None else None
                        ),
                    )
                except Exception:
                    # Committed child receipts below remain independently
                    # replayable. An unavailable archive cannot authorize any
                    # uncommitted child because its frozen binding check fails.
                    daily_exit_binding = None
        if daily_scope_context is not None and saved_close_plan is None and record is not None:
            with self._manual_daily_scope_source_scope(
                context=daily_scope_context,
                policy_id=record.get("plan", {}).get("policy_id"),
                calendar_id=record.get("plan", {}).get("calendar_id"),
                preset_binding=preset_binding, bind_preset=bind_preset,
                expected_binding=record.get("bindings", {}).get("daily_scope_binding"),
                daily_exit_binding=daily_exit_binding,
            ) as scope_handle:
                record = prepare_confirmation(
                    self, request=body, preset_binding=preset_binding,
                    bind_preset=bind_preset,
                    daily_scope_context=scope_handle.context,
                    daily_exit_binding=daily_exit_binding,
                )
        else:
            record = prepare_confirmation(
                self, request=body, preset_binding=preset_binding,
                bind_preset=bind_preset,
                daily_scope_context=daily_scope_context,
                daily_exit_binding=daily_exit_binding,
            )
        if record.get("schema") == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1":
            return record
        if record.get("schema") != "AQN-CLOSE-AVAILABLE-PREVIEW-PLAN/1":
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_PREVIEW_INVALID", "close preview record is invalid")
        holder = self._close_available_preview_scope
        previous = getattr(holder, "value", None)
        holder.value = (record, preset_binding, bind_preset, daily_scope_context,
                        daily_exit_binding)
        try:
            result = self.close_available(
                command_key=body["command_key"], policy_id=record["plan"]["policy_id"],
                calendar_id=record["plan"]["calendar_id"],
            )
        finally:
            holder.value = previous
        state = self._ledger.snapshot()
        reasons = [reason for item in result.get("items", ())
                   for reason in item.get("residual_reasons", ())]
        requires_new = any(any(part in reason for part in ("STALE", "EXPIRED", "INVALIDATED", "CHANGED"))
                           for reason in reasons)
        return {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM/1",
            "operation": "CLOSE_AVAILABLE", "status": result["status"],
            "preview_id": body["preview_id"], "account_id": state["account_id"],
            "ledger_version": state["version"], "operation_receipt": result,
            "retry_same_confirmation": result["status"] == "RECOVERY_REQUIRED",
            "requires_new_preview": requires_new,
        }

    @_paper_operation
    def prepare_close_available_replay(self, *, command_key: str) -> None:
        """Repair an exact interrupted close handle before readiness reads."""
        if not isinstance(command_key, str) or not command_key:
            raise ApplicationRuntimeError(
                "CLOSE_AVAILABLE_COMMAND_KEY_INVALID", "command_key is required"
            )
        store = self._session_store
        if store is None:
            raise ApplicationRuntimeError(
                "CLOSE_AVAILABLE_SESSION_REQUIRED",
                "close available requires durable Paper session state",
            )
        plan = store.load_close_available_plan(command_key)
        repair_keys = ["close-available-plan:" + command_key]
        if plan is not None:
            repair_keys.extend(
                "control:MANUAL_ORDER:" + child["command_key"]
                for item in plan.get("items", ())
                for child in item.get("children", ())
                if type(child) is dict and isinstance(child.get("command_key"), str)
            )
        self._assert_runtime_active(repair_key=tuple(repair_keys))

    @_paper_operation
    def close_available(
        self, *, command_key: str, policy_id: str, calendar_id: str,
    ) -> dict:
        """Submit the persisted, lot-bound set of currently sellable positions.

        Every child remains an ordinary manual order and therefore traverses
        the coordinator, policy and ledger acceptance path unchanged.
        """
        from aq_next.execution.close_available import (
            CloseAvailableError,
            available_from_initial_lots,
            read_exact_manual_proof,
        )
        from aq_next.execution.close_available_preview import check_current, quote_commit_scope
        from aq_next.execution.close_available_continuation import continuation_state

        if not isinstance(command_key, str) or not command_key:
            raise ApplicationRuntimeError(
                "CLOSE_AVAILABLE_COMMAND_KEY_INVALID", "command_key is required"
            )
        store = self._session_store
        if store is None:
            raise ApplicationRuntimeError(
                "CLOSE_AVAILABLE_SESSION_REQUIRED",
                "close available requires durable Paper session state",
            )
        plan = store.load_close_available_plan(command_key)
        execution_scope = getattr(self._close_available_preview_scope, "value", None)
        if (type(execution_scope) is not tuple or len(execution_scope) != 5
                or plan is None or canonical(execution_scope[0].get("plan")) != canonical(plan)
                or execution_scope[0].get("plan", {}).get("command_key") != command_key):
            raise ApplicationRuntimeError(
                "CLOSE_AVAILABLE_CONFIRMATION_REQUIRED", "close available requires an explicitly confirmed frozen preview",
            )
        (preview_record, preset_binding, bind_preset, daily_scope_context,
         daily_exit_binding) = execution_scope
        repair_keys = ["close-available-plan:" + command_key]
        if plan is not None:
            repair_keys.extend(
                "control:MANUAL_ORDER:" + child["command_key"]
                for item in plan.get("items", ())
                for child in item.get("children", ())
                if type(child) is dict and isinstance(child.get("command_key"), str)
            )
        self._assert_runtime_active(repair_key=tuple(repair_keys))
        state = self._ledger.snapshot()
        if state.get("origin") != "PAPER_DEFAULT":
            raise ApplicationRuntimeError(
                "PAPER_DEFAULT_ACCOUNT_REQUIRED", "close available requires a Paper default account"
            )
        if (
            plan.get("schema") != "AQN-CLOSE-AVAILABLE/1"
            or plan.get("command_key") != command_key
            or plan.get("account_id") != state.get("account_id")
            or plan.get("policy_id") != policy_id
            or plan.get("calendar_id") != calendar_id
            or type(plan.get("items")) is not list
        ):
            raise ApplicationRuntimeError(
                "CLOSE_AVAILABLE_PLAN_BINDING_INVALID",
                "the durable close plan does not match this account and policy",
            )
        daily_scope_position_change_ids = tuple(sorted({
            item.get("instrument_id")
            for item in plan.get("items", ())
            if type(item) is dict and type(item.get("instrument_id")) is str
        }))

        receipts: dict[str, dict] = {}
        failures: dict[str, str] = {}
        explained_versions = {plan["initial_ledger_version"]}
        _session_meta, session_rows = store.load()
        for _key, kind, body, _binding_hash, _seq in session_rows:
            if kind not in {"ACCEPTANCE", "CONTROL", "CONFIRMATION"}:
                continue
            binding = body.get("binding") if type(body) is dict else None
            explained = (
                binding.get("command_version")
                if kind == "ACCEPTANCE" and type(binding) is dict
                else binding.get("ledger_version") if type(binding) is dict else None
            )
            if type(explained) is int:
                explained_versions.add(explained)
        for item in plan.get("items", ()):
            recovered_order_ids: set[str] = set()
            recovered_allocations: dict[str, list] = {}
            committed_by_key: dict[str, dict] = {}
            recorded_by_key: dict[str, dict] = {}
            for child in item.get("children", ()):
                full_child = {
                    **dict(child),
                    "instrument_id": item["instrument_id"],
                    "initial_lots": list(item.get("initial_lots", ())),
                }
                proof = read_exact_manual_proof(
                    self._coordinator, full_child, plan
                )
                if proof is None:
                    continue
                committed = proof["receipt"]
                expected = proof.get("expected_version")
                version = committed.get("version")
                if (
                    type(expected) is not int
                    or type(version) is not int
                    or version != expected + 1
                    or expected not in explained_versions
                ):
                    raise ApplicationRuntimeError(
                        "PAPER_SESSION_RECOVERY_FAILED",
                        "close child does not immediately follow an explained ledger version",
                    )
                explained_versions.add(version)
                order_id = committed.get("order_id")
                if type(order_id) is not str or not order_id:
                    raise ApplicationRuntimeError(
                        "CLOSE_AVAILABLE_RECEIPT_INVALID",
                        "a durable child receipt has no order id",
                    )
                committed_by_key[child["command_key"]] = committed
                recovered_order_ids.add(order_id)
                recovered_allocations[order_id] = proof["initial_lot_allocations"]
                recorded = store.load_control_receipt(
                    action="MANUAL_ORDER", control_key=child["command_key"]
                )
                if recorded is not None:
                    if _fingerprint(recorded) != _fingerprint(committed):
                        raise ApplicationRuntimeError(
                            "CLOSE_AVAILABLE_RECEIPT_CONFLICT",
                            "the child ledger and session receipts disagree",
                        )
                    recorded_by_key[child["command_key"]] = recorded
                elif state.get("version") == version:
                    try:
                        store.record_control(
                            action="MANUAL_ORDER",
                            control_key=child["command_key"],
                            receipt=committed,
                            ledger_state=state,
                        )
                        store.clear_provisional_ledger_anchor()
                        self._anchored_ledger_version = state["version"]
                        self._anchored_ledger_state_hash = _anchor_digest(state)
                        recorded_by_key[child["command_key"]] = committed
                    except Exception as exc:
                        raise ApplicationRuntimeError(
                            "MANUAL_ORDER_RESULT_UNKNOWN",
                            "the exact child receipt is durable but its session anchor is not repaired",
                        ) from exc
                receipts[child["command_key"]] = dict(committed)
            uncommitted_children = [
                child for child in item.get("children", ())
                if child["command_key"] not in committed_by_key
            ]
            if uncommitted_children:
                current_target = self._manual_order_target_date(
                    plan["policy_id"], plan["calendar_id"], reading=self._ledger.clock(),
                )
                if current_target != plan.get("target_date"):
                    for child in uncommitted_children:
                        failures[child["command_key"]] = "STALE_PLAN"
                    continue
            for child in item.get("children", ()):
                full_child = {
                    **dict(child),
                    "instrument_id": item["instrument_id"],
                    "initial_lots": list(item.get("initial_lots", ())),
                }
                child_key = full_child["command_key"]
                try:
                    committed = committed_by_key.get(child_key)
                    if committed is not None:
                        # The original receipt remains valid after expiry,
                        # pause, a fill or unrelated new holdings. It creates
                        # no new acceptance and must precede current checks.
                        receipts[child_key] = dict(committed)
                        continue
                    current = continuation_state(self, preview_record)
                    daily_scope_binding = preview_record.get("bindings", {}).get("daily_scope_binding")
                    if daily_scope_binding is not None:
                        with self._manual_daily_scope_source_scope(
                            context=daily_scope_context, policy_id=plan["policy_id"],
                            calendar_id=plan["calendar_id"],
                            preset_binding=preset_binding, bind_preset=bind_preset,
                            expected_binding=daily_scope_binding,
                            expected_ledger_state=current, allow_book_change=True,
                            allow_position_change_ids=daily_scope_position_change_ids,
                            daily_exit_binding=daily_exit_binding,
                            allow_frozen_exit_resume=bool(receipts),
                        ) as scope_handle:
                            stale = check_current(
                                self, preview_record, preset_binding=preset_binding,
                                bind_preset=bind_preset, expected_ledger_state=current,
                                daily_scope_context=scope_handle.context,
                                daily_scope_position_change_ids=daily_scope_position_change_ids,
                                daily_exit_binding=daily_exit_binding,
                            )
                    else:
                        stale = check_current(
                            self, preview_record, preset_binding=preset_binding,
                            bind_preset=bind_preset, expected_ledger_state=current,
                            daily_scope_context=daily_scope_context,
                            daily_scope_position_change_ids=daily_scope_position_change_ids,
                            daily_exit_binding=daily_exit_binding,
                        )
                    if stale is not None:
                        raise CloseAvailableError(stale[1])
                    lot_state = {**current, "_close_target_date": plan["target_date"]}
                    available = available_from_initial_lots(
                        lot_state,
                        item,
                        allowed_order_ids=frozenset(recovered_order_ids),
                        allowed_lot_allocations=recovered_allocations,
                    )
                    if committed is None and available < full_child["quantity"]:
                        failures[child_key] = "INITIAL_LOTS_UNAVAILABLE"
                        break
                    receipt = recorded_by_key.get(child_key)
                    if receipt is None:
                        acceptance_checked = False
                        active_scope = {}

                        def final_close_guard():
                            nonlocal acceptance_checked
                            if acceptance_checked:
                                # The same Session fence also covers the
                                # original post-commit durability observation.
                                # It must finish the already durable command,
                                # not compare that command with its old input.
                                return
                            scope_handle = active_scope.get("handle")
                            if scope_handle is not None:
                                scope_handle.assert_current()
                            refusal = check_current(
                                self, preview_record, preset_binding=preset_binding,
                                bind_preset=bind_preset, expected_ledger_state=current,
                                check_quotes=False,
                                daily_scope_context=(
                                    scope_handle.context if scope_handle is not None
                                    else daily_scope_context
                                ),
                                daily_scope_position_change_ids=daily_scope_position_change_ids,
                                daily_exit_binding=daily_exit_binding,
                            )
                            if refusal is not None:
                                raise LedgerError(refusal[1])
                            raw = getattr(self._coordinator, "_coordinator", self._coordinator)
                            raw._assert_profile_transfer_acceptance_allowed()
                            acceptance_checked = True

                        if daily_scope_binding is not None:
                            with self._manual_daily_scope_source_scope(
                                context=daily_scope_context,
                                policy_id=plan["policy_id"],
                                calendar_id=plan["calendar_id"],
                                preset_binding=preset_binding,
                                bind_preset=bind_preset,
                                expected_binding=daily_scope_binding,
                                expected_ledger_state=current,
                                allow_book_change=True,
                                allow_position_change_ids=daily_scope_position_change_ids,
                                daily_exit_binding=daily_exit_binding,
                                allow_frozen_exit_resume=bool(receipts),
                                command_key=child_key,
                                expected_order={
                                    "command_key": child_key,
                                    "instrument_id": full_child["instrument_id"],
                                    "side": "SELL",
                                    "quantity": full_child["quantity"],
                                    "limit_price": full_child["limit_price"],
                                    "target_date": plan["target_date"],
                                    "policy_id": plan["policy_id"],
                                    "calendar_id": plan["calendar_id"],
                                },
                                expected_ledger_version=current.get("version"),
                                instrument_id=full_child["instrument_id"],
                                side="SELL",
                            ) as scope_handle:
                                active_scope["handle"] = scope_handle
                                try:
                                    receipt = self.submit_manual_order(
                                        command_key=child_key,
                                        instrument_id=full_child["instrument_id"],
                                        side="SELL",
                                        quantity=full_child["quantity"],
                                        limit_price=full_child["limit_price"],
                                        policy_id=plan["policy_id"],
                                        calendar_id=plan["calendar_id"],
                                        _acceptance_guard=final_close_guard,
                                        _acceptance_scope=lambda: quote_commit_scope(self, preview_record),
                                    )
                                finally:
                                    active_scope.pop("handle", None)
                        else:
                            receipt = self.submit_manual_order(
                                command_key=child_key,
                                instrument_id=full_child["instrument_id"],
                                side="SELL",
                                quantity=full_child["quantity"],
                                limit_price=full_child["limit_price"],
                                policy_id=plan["policy_id"],
                                calendar_id=plan["calendar_id"],
                                _acceptance_guard=final_close_guard,
                                _acceptance_scope=lambda: quote_commit_scope(self, preview_record),
                            )
                    receipts[child_key] = dict(receipt)
                    order_id = receipt.get("order_id")
                    if type(order_id) is str and order_id:
                        recovered_order_ids.add(order_id)
                        accepted_proof = read_exact_manual_proof(self._coordinator, full_child, plan)
                        if accepted_proof is None:
                            raise ApplicationRuntimeError("MANUAL_ORDER_RESULT_UNKNOWN", "close child receipt cannot be verified")
                        recovered_allocations[order_id] = accepted_proof["initial_lot_allocations"]
                        after_child = self._ledger.snapshot()
                        after_child["_close_target_date"] = plan["target_date"]
                        available_from_initial_lots(
                            after_child,
                            item,
                            allowed_order_ids=frozenset(recovered_order_ids),
                            allowed_lot_allocations=recovered_allocations,
                        )
                except Exception as exc:
                    cause = exc.__cause__ if getattr(exc, "code", None) == "MANUAL_ORDER_REJECTED" else exc
                    code = getattr(cause, "code", None)
                    failures[child_key] = code if isinstance(code, str) else "CLOSE_AVAILABLE_RESULT_UNKNOWN"
                    from aq_next.execution.close_available import ledger_command_key
                    try:
                        observed = self._ledger.command_receipt(ledger_command_key(child_key))
                        if observed.get("status") != "ABSENT":
                            failures[child_key] = "CLOSE_AVAILABLE_RESULT_UNKNOWN"
                    except Exception:
                        failures[child_key] = "CLOSE_AVAILABLE_RESULT_UNKNOWN"
                    break

        return self._project_close_available_result(plan, receipts, failures)

    @_paper_operation
    def list_close_available_archives(self, *, cursor=None, limit=20) -> dict:
        """Discover reassembly archives using the bound account identity only."""
        from aq_next.execution.close_available_archives import list_close_available_archives
        meta = getattr(self, "_session_metadata", None)
        if not isinstance(meta, Mapping) or not meta.get("account_id"):
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_SESSION_REQUIRED", "archive discovery needs an account-bound owner")
        return list_close_available_archives(
            self._profile_dir, profile_lease=self.profile_lease,
            account_id=meta["account_id"], cursor=cursor, limit=limit,
        )

    @_paper_operation
    def list_archived_close_available_results(self, *, archive_ref, cursor=None, limit=20) -> dict:
        """Read archived plans without asking the current financial owners."""
        from aq_next.execution.close_available_archives import list_archived_close_available_results
        meta = getattr(self, "_session_metadata", None)
        if not isinstance(meta, Mapping) or not meta.get("account_id"):
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_SESSION_REQUIRED", "archive discovery needs an account-bound owner")
        return list_archived_close_available_results(
            self._profile_dir, profile_lease=self.profile_lease, account_id=meta["account_id"],
            archive_ref=archive_ref, cursor=cursor, limit=limit,
        )

    @_paper_operation
    def list_close_available_results(self, *, cursor=None, limit=20) -> dict:
        """Discover persisted batches without preparing or resuming them."""
        from aq_next.execution.close_available_directory import list_close_available_results_from_session
        if self._session_store is None:
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_SESSION_REQUIRED", "close directory needs its original Session")
        page = list_close_available_results_from_session(
            self._session_store, cursor=cursor, limit=limit,
            result_reader=self._read_close_available_plan_result,
        )
        if page["account_id"] != self._ledger.snapshot().get("account_id"):
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_ACCOUNT_MISMATCH", "close directory belongs to another account")
        return page

    @_paper_operation
    def read_close_available_result(self, *, command_key: str) -> dict:
        """Read an old or current batch without confirming or submitting it."""
        if not isinstance(command_key, str) or not 1 <= len(command_key) <= 256:
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_COMMAND_KEY_INVALID", "command_key is required")
        if self._session_store is None:
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_SESSION_REQUIRED", "close result needs its original Session")
        plan = self._session_store.load_close_available_plan(command_key)
        if plan is None:
            current = self._ledger.snapshot()
            return {
                "schema": "AQN-CLOSE-AVAILABLE-RESULT/1", "status": "UNKNOWN",
                "command_key": command_key, "error_code": "CLOSE_AVAILABLE_PLAN_NOT_FOUND",
                "account_id": current.get("account_id"), "ledger_version": current.get("version"),
                "read_only": True, "requires_new_preview": True,
                "receipt_state_meaning": "ACCEPTED_IS_NOT_FILLED", "items": [],
            }
        return self._read_close_available_plan_result(plan)

    def _read_close_available_plan_result(self, plan: dict) -> dict:
        """Project an original Session-verified plan using exact Ledger receipts."""
        from aq_next.execution.close_available import flatten_children, read_exact_manual_proof
        if plan.get("account_id") != self._ledger.snapshot().get("account_id"):
            raise ApplicationRuntimeError("CLOSE_AVAILABLE_ACCOUNT_MISMATCH", "close plan belongs to another account")
        receipts, failures = {}, {}
        for child in flatten_children(plan):
            try:
                proof = read_exact_manual_proof(self._coordinator, child, plan)
                if proof is not None:
                    receipts[child["command_key"]] = dict(proof["receipt"])
                else:
                    failures[child["command_key"]] = "CLOSE_AVAILABLE_CONFIRMATION_REQUIRED"
            except Exception:
                failures[child["command_key"]] = "CLOSE_AVAILABLE_RESULT_UNKNOWN"
        result = self._project_close_available_result(plan, receipts, failures)
        return {**result, "read_only": True, "requires_new_preview": bool(failures)}

    def _project_close_available_result(self, plan, receipts, failures):
        command_key = plan["command_key"]
        result_items: list[dict] = []
        any_accepted = False
        any_residual = False
        any_pending_fill = False
        final_ledger = self._ledger.snapshot()
        for item in plan.get("items", ()):
            identity = canonical_instrument_identity if item.get("canonical_identity") is True else lambda value: value
            item_receipts = [
                receipts[child["command_key"]]
                for child in item.get("children", ())
                if child["command_key"] in receipts
            ]
            submitted = sum(
                child["quantity"]
                for child in item.get("children", ())
                if child["command_key"] in receipts
            )
            reasons = list(item.get("initial_residual_reasons", ()))
            for child in item.get("children", ()):
                failure = failures.get(child["command_key"])
                if failure and failure not in reasons:
                    reasons.append(failure)
            residual = item["held_quantity"] - submitted
            order_states: list[dict] = []
            pending_fill_quantity = 0
            filled_quantity = 0
            terminal_without_fill_quantity = 0
            for child in item.get("children", ()):
                receipt = receipts.get(child["command_key"])
                if receipt is None:
                    continue
                order_id = receipt.get("order_id")
                current_order = final_ledger.get("orders", {}).get(order_id, {})
                current_state = current_order.get("state")
                order_states.append(
                    {"order_id": order_id, "state": current_state}
                )
                progress = current_order.get("fill_progress")
                if isinstance(progress, dict):
                    filled = progress.get("filled_quantity")
                    remaining = progress.get("remaining_quantity")
                    cancelled = progress.get("cancelled_quantity")
                    if (any(type(value) is not int or value < 0 for value in (filled, remaining, cancelled))
                            or filled + remaining + cancelled != child["quantity"]):
                        failures[child["command_key"]] = "CLOSE_AVAILABLE_RESULT_UNKNOWN"
                        reasons.append("CLOSE_AVAILABLE_PROGRESS_UNAVAILABLE")
                        continue
                    filled_quantity += filled
                    if current_state in TERMINAL:
                        terminal_without_fill_quantity += child["quantity"] - filled
                    else:
                        pending_fill_quantity += remaining
                elif current_state == "FILLED":
                    filled_quantity += child["quantity"]
                elif current_state in TERMINAL:
                    terminal_without_fill_quantity += child["quantity"]
                elif current_state == "ACCEPTED":
                    pending_fill_quantity += child["quantity"]
                else:
                    failures[child["command_key"]] = "CLOSE_AVAILABLE_RESULT_UNKNOWN"
                    reasons.append("CLOSE_AVAILABLE_PROGRESS_UNAVAILABLE")
            any_accepted = any_accepted or bool(item_receipts)
            any_residual = any_residual or residual > 0
            any_pending_fill = any_pending_fill or pending_fill_quantity > 0
            result_items.append(
                {
                    "instrument_id": item["instrument_id"],
                    "initial_held_quantity": item["held_quantity"],
                    "initial_sellable_quantity": item["initial_sellable_quantity"],
                    "initial_reserved_quantity": item["reserved_quantity"],
                    "planned_quantity": item["planned_quantity"],
                    "submitted_quantity": submitted,
                    "accepted_receipt_quantity": submitted,
                    "pending_fill_quantity": pending_fill_quantity,
                    "filled_quantity": filled_quantity,
                    "terminal_without_fill_quantity": terminal_without_fill_quantity,
                    "residual_quantity": residual,
                    "residual_scope": "INITIAL_BATCH_UNSUBMITTED",
                    "current_position_quantity": sum(
                        lot.get("quantity", 0)
                        for lot in final_ledger.get("lots", ())
                        if identity(lot.get("instrument_id")) == identity(item["instrument_id"])
                    ),
                    "residual_reasons": reasons,
                    "limit_price": item.get("limit_price"),
                    "receipts": item_receipts,
                    "order_states": order_states,
                }
            )
        recovery_required = any(
            "UNKNOWN" in reason or "RECOVERY" in reason for reason in failures.values()
        )
        status = (
            "RECOVERY_REQUIRED"
            if recovery_required
            else "SUBMITTED"
            if any_accepted and not any_residual
            else "PARTIAL"
            if any_accepted
            else "NO_AVAILABLE"
        )
        return {
            "schema": "AQN-CLOSE-AVAILABLE-RESULT/1",
            "status": status,
            "command_key": command_key,
            "account_id": final_ledger.get("account_id"),
            "ledger_version": final_ledger.get("version"),
            "initial_ledger_version": plan.get("initial_ledger_version"),
            "target_date": plan.get("target_date"),
            "receipt_state_meaning": "ACCEPTED_IS_NOT_FILLED",
            "completion_state": (
                "RECOVERY_REQUIRED"
                if recovery_required
                else "AWAITING_FILLS"
                if any_pending_fill
                else "ORDERS_TERMINAL"
                if any_accepted
                else "NO_ORDERS_SUBMITTED"
            ),
            "items": result_items,
            "account_scope": "PAPER_CASH_SPOT_ONLY",
            "credit_capability": False,
            "short_capability": False,
            "broker_capability": False,
            "live_capability": False,
        }

    @_paper_operation
    def pause(self, control_key: str, *, cancel_pending: bool = True,
              cancellation_owner=None) -> dict:
        return self._control(
            "pause", control_key, cancel_pending=cancel_pending,
            cancellation_owner=cancellation_owner,
        )

    @_paper_operation
    def stop(self, control_key: str, *, cancel_pending: bool = True,
             cancellation_owner=None) -> dict:
        return self._control(
            "stop", control_key, cancel_pending=cancel_pending,
            cancellation_owner=cancellation_owner,
        )

    def assert_restore_marker_absent(self) -> None:
        """Expose the current restore barrier to the owning PaperApplication."""
        _check_restore_marker_absent(self._profile_dir, self.profile_lease)

    def bind_emergency_control_owner(self, scheduler) -> None:
        from aq_next.paper_scheduler import PaperScheduler

        if (type(scheduler) is not PaperScheduler
                or getattr(scheduler, "_profile_lease", None) is not self.profile_lease):
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_OWNER_INVALID", "scheduler is not bound to this runtime lease",
            )
        if self._emergency_control_owner not in {None, scheduler}:
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_OWNER_CONFLICT", "runtime already has another scheduler owner",
            )
        coordinator = getattr(self._coordinator, "_coordinator", self._coordinator)
        binder = getattr(coordinator, "bind_emergency_control_owner", None)
        if not callable(binder):
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_OWNER_INVALID", "coordinator cannot bind the scheduler owner",
            )
        binder(scheduler)
        self._emergency_control_owner = scheduler

    def _assert_team_recovery_permit_current(self, permit) -> None:
        gate = getattr(self, "_automatic_permit_gate", None)
        verifier = getattr(gate, "assert_team_recovery_permit", None)
        if not callable(verifier):
            raise ApplicationRuntimeError(
                "PAPER_TEAM_RECOVERY_PERMIT_INVALID",
                "the original Paper recovery permit owner is unavailable",
            )
        try:
            verifier(
                permit,
                subject_id=getattr(permit, "subject_id", None),
                attempt_id=getattr(permit, "attempt_id", None),
                task_id=getattr(permit, "task_id", None),
            )
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PAPER_TEAM_RECOVERY_PERMIT_INVALID",
                "the original Paper recovery permit is stale or superseded",
            ) from exc
        self._assert_emergency_stop_clear()
        scheduler = self._emergency_control_owner
        recovery_status = getattr(scheduler, "team_recovery_status", None)
        status_reader = getattr(scheduler, "status", None)
        if not callable(recovery_status) or not callable(status_reader):
            raise ApplicationRuntimeError(
                "PAPER_TEAM_RECOVERY_OWNER_UNAVAILABLE",
                "the original recovery subject owner is unavailable",
            )
        try:
            projection = recovery_status()
            plan = status_reader().get("plan_state")
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PAPER_TEAM_RECOVERY_OWNER_UNAVAILABLE",
                "the original recovery subject could not be verified",
            ) from exc
        current = projection.get("subject") if isinstance(projection, Mapping) else None
        attempt = projection.get("attempt") if isinstance(projection, Mapping) else None
        if (not isinstance(current, Mapping)
                or current.get("subject_id") != permit.subject_id
                or current.get("requested_action") not in {"PAUSE", "STOP"}
                or not isinstance(attempt, Mapping)
                or attempt.get("attempt_id") != permit.attempt_id
                or attempt.get("task_id") != permit.task_id
                or attempt.get("status") != "EVALUATING"
                or plan not in {"PAUSED", "STOPPED"}):
            raise ApplicationRuntimeError(
                "PAPER_TEAM_RECOVERY_SUPERSEDED",
                "the original PAUSE or STOP generation is no longer current",
            )

    def _assert_emergency_stop_clear(self) -> None:
        owner = self._emergency_control_owner
        if owner is None:
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_OWNER_UNAVAILABLE", "scheduler owner is not bound",
            )
        try:
            status = owner.emergency_stop_status()
        except Exception as exc:
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_STATUS_UNAVAILABLE", "scheduler latch could not be verified",
            ) from exc
        if type(status) is not dict or type(status.get("active")) is not bool:
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_STATUS_UNAVAILABLE", "scheduler latch projection is invalid",
            )
        if status["active"]:
            raise ApplicationRuntimeError(
                "PAPER_EMERGENCY_STOP_ACTIVE", "operator emergency stop is active",
            )

    def team_recovery_identity(
        self, team_run_id: str, *, account_id: str, profile_id: str,
        expected_task_id: str | None = None, expected_result_id: str | None = None,
    ) -> dict[str, Any]:
        """Build a recovery identity from the exact persisted @2 Team owners."""
        from aq_next.research.team_binding import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
        from aq_next.research.team_records import TeamRecordStore
        from aq_next.research.team_runtime import trusted_runtime_identity

        store = self._team_record_store
        if (self._mode != "PAPER" or self._decision_schema_version != 2
                or type(store) is not TeamRecordStore
                or type(team_run_id) is not str or not team_run_id
                or type(account_id) is not str or not account_id
                or type(profile_id) is not str or not profile_id):
            raise ApplicationRuntimeError(
                "TEAM_RECOVERY_SOURCE_UNAVAILABLE", "completed Paper team records are unavailable",
            )
        try:
            session_store = self._session_store
            if session_store is None:
                raise ValueError("SESSION_STORE_UNAVAILABLE")
            session_meta = session_store.verify_context(
                ledger_state=self._ledger.snapshot(),
                strategy_version=self._strategy_version,
                jobs_path=self._coordinator.jobs_path,
            )
            if session_meta != self._session_metadata:
                raise ValueError("SESSION_CONTEXT_CHANGED")
            trusted = trusted_runtime_identity(session_meta)
            if (trusted.get("account_id") != account_id
                    or trusted.get("profile_id") != profile_id):
                raise ValueError("SESSION_IDENTITY_MISMATCH")
            binding = store.get_binding(team_run_id)
            runs = [row for row in store.list_runs() if row.get("run_id") == team_run_id]
            roles = list(store.list_roles(team_run_id))
            if (type(binding) is not dict or len(runs) != 1 or type(runs[0]) is not dict):
                raise ValueError("TEAM_RUN_NOT_UNIQUE")
            run = runs[0]
            if (
                binding.get("run_id") != team_run_id
                or binding.get("task_id") != run.get("task_id")
                or binding.get("binding_hash") != run.get("team_binding_hash")
                or binding.get("account_id") != trusted["account_id"]
                or binding.get("profile_id") != trusted["profile_id"]
                or binding.get("account_profile_binding_id") != trusted["account_profile_binding_id"]
                or run.get("mode") != "PAPER"
                or run.get("role_spec_version") != ROLE_SPEC_VERSION
                or run.get("status") != "COMPLETED"
                or run.get("error") is not None
                or type(run.get("completed_at")) is not str
                or not run["completed_at"]
                or type(run.get("result_id")) is not str
                or not run["result_id"]
                or ((expected_task_id is None) != (expected_result_id is None))
                or (expected_task_id is not None and (
                    type(expected_task_id) is not str or not expected_task_id
                    or run.get("task_id") != expected_task_id
                ))
                or (expected_result_id is not None and (
                    type(expected_result_id) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", expected_result_id) is None
                    or run.get("result_id") != expected_result_id
                ))
                or run.get("role_order") != ["evidence_service", *MODEL_ROLE_IDS]
                or type(binding.get("binding_hash")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", binding["binding_hash"]) is None
            ):
                raise ValueError("TEAM_RUN_BINDING_MISMATCH")
            model_roles = [row for row in roles if row.get("role_id") in MODEL_ROLE_IDS]
            service_rows = [row for row in roles if row.get("role_id") == "evidence_service"]
            by_role = {row.get("role_id"): row for row in model_roles}
            if (len(roles) != len(MODEL_ROLE_IDS) + 1
                    or len(model_roles) != len(MODEL_ROLE_IDS)
                    or set(by_role) != set(MODEL_ROLE_IDS)
                    or len(service_rows) != 1
                    or service_rows[0].get("status") != "COMPLETED"
                    or service_rows[0].get("team_binding_hash") != binding["binding_hash"]):
                raise ValueError("TEAM_ROLE_SET_INCOMPLETE")
            role_record_ids = []
            for role_id in MODEL_ROLE_IDS:
                role = by_role[role_id]
                if (role.get("run_id") != team_run_id
                        or role.get("task_id") != run.get("task_id")
                        or role.get("role_kind") != "MODEL"
                        or role.get("status") != "COMPLETED"
                        or role.get("error") is not None
                        or role.get("team_binding_hash") != binding["binding_hash"]
                        or type(role.get("record_id")) is not str
                        or not role["record_id"]
                        or type(role.get("completed_at")) is not str
                        or not role["completed_at"]):
                    raise ValueError("TEAM_ROLE_INCOMPLETE")
                role_record_ids.append(role["record_id"])
            return {
                "schema": "AQN-PAPER-TEAM-RECOVERY-IDENTITY/1",
                "run_id": team_run_id,
                "task_id": run["task_id"],
                "team_binding_hash": binding["binding_hash"],
                "account_id": trusted["account_id"],
                "profile_id": trusted["profile_id"],
                "role_record_ids": sorted(role_record_ids),
            }
        except ApplicationRuntimeError:
            raise
        except Exception as exc:
            raise ApplicationRuntimeError(
                "TEAM_RECOVERY_SOURCE_INVALID", "persisted team recovery evidence is invalid",
            ) from exc

    @_paper_operation
    def resume(self, control_key: str, *, resume_mutation_guard=None) -> dict:
        return self._control("resume", control_key, resume_mutation_guard=resume_mutation_guard)

    def _control(self, action: str, control_key: str, *, cancel_pending: bool = True,
                 resume_mutation_guard=None, cancellation_owner=None) -> dict:
        repair_key = "control:" + action + ":" + control_key
        self._assert_runtime_active(repair_key=repair_key)
        if action == "resume":
            self._assert_emergency_stop_clear()
        if self._session_store is not None:
            # Return the exact previously verified control receipt before the
            # coordinator sees this request.  In particular, a new runtime
            # policy may preserve pending tails where an older receipt had
            # already canceled them; replay must retain its original details.
            recorded = self._session_store.load_control_receipt(
                action=action, control_key=control_key,
            )
            if recorded is not None:
                return recorded
        receipt = (
            self._coordinator.resume(control_key, **({"resume_mutation_guard": resume_mutation_guard}
                                     if resume_mutation_guard is not None else {}))
            if action == "resume" else self._coordinator.stop(
                control_key, action=action, cancel_pending=cancel_pending,
                cancellation_owner=cancellation_owner,
            )
        )
        if self._session_store is not None:
            try:
                control_receipt = receipt if action == "resume" else receipt.get("control")
                versions = [control_receipt.get("version")]
                if action != "resume":
                    versions.extend(
                        item.get("version") for item in receipt.get("cancellations", [])
                        if type(item) is dict and type(item.get("version")) is int
                    )
                final_version = max(item for item in versions if type(item) is int)
                ledger_state = self._ledger.snapshot()
                # A nested later control persists its own exact handle.  Do
                # not assign its state to this earlier receipt.
                if ledger_state["version"] != final_version:
                    return receipt
                if (
                    type(control_receipt) is not dict
                    or control_receipt.get("action") != action
                    or control_receipt.get("new_enabled") is not (action == "resume")
                    or ledger_state["new_enabled"] is not (action == "resume")
                ):
                    raise ApplicationRuntimeError(
                        "CONTROL_RESULT_UNKNOWN", "control receipt does not match its exact ledger state"
                    )
                self._session_store.record_control(
                    action=action, control_key=control_key, receipt=receipt,
                    ledger_state=ledger_state,
                )
                self._session_store.clear_provisional_ledger_anchor()
                self._anchored_ledger_version = ledger_state["version"]
                self._anchored_ledger_state_hash = _anchor_digest(ledger_state)
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "CONTROL_RESULT_UNKNOWN", "control may be durable but its session handle was not persisted"
                ) from exc
        return receipt

    @_paper_operation
    def import_snapshot(
        self,
        payload: str | bytes,
        *,
        cutoff: datetime,
        synthetic: bool = False,
        source_origin: SourceOrigin | None = None,
        _research_only: bool = False,
    ) -> Snapshot:
        return super().import_snapshot(
            payload,
            cutoff=cutoff,
            synthetic=synthetic,
            source_origin=source_origin,
            _research_only=_research_only,
        )

    @_paper_operation
    def research_snapshot(
        self, snapshot: Snapshot, *, task_id: str, expires_at: datetime,
        symbols: Sequence[str], mode: str,
        bounded_not_before: datetime | str | None = None,
        bounded_not_after: datetime | str | None = None,
        preset_activation_binding: Mapping[str, Any] | None = None,
        recovery_context: Mapping[str, Any] | None = None,
        daily_execution_configuration: Mapping[str, Any] | None = None,
        daily_scope_task=None,
        personal_research_application=None,
    ) -> RuntimeResearchResult:
        self._assert_emergency_stop_clear()
        if recovery_context is not None:
            gate = getattr(self, "_automatic_permit_gate", None)
            permit_reader = getattr(gate, "current_team_recovery_permit", None)
            permit = permit_reader() if callable(permit_reader) else None
            if (type(recovery_context) is not dict
                    or set(recovery_context) != {
                        "schema", "subject_id", "attempt_id", "task_id", "action",
                    }
                    or recovery_context.get("task_id") != task_id
                    or recovery_context.get("action") not in {"PAUSE", "STOP"}):
                raise ApplicationRuntimeError(
                    "PAPER_TEAM_RECOVERY_CONTEXT_INVALID",
                    "the recovery task is not bound to the current stopped generation",
                )
            try:
                verifier = getattr(gate, "assert_team_recovery_permit", None)
                if not callable(verifier):
                    raise ValueError
                verifier(
                    permit,
                    subject_id=recovery_context["subject_id"],
                    attempt_id=recovery_context["attempt_id"],
                    task_id=task_id,
                )
            except Exception as exc:
                raise ApplicationRuntimeError(
                    "PAPER_TEAM_RECOVERY_PERMIT_INVALID",
                    "the recovery task permit is absent or stale",
                ) from exc
        with self._daily_research_execution_scope(
            daily_execution_configuration, preset_activation_binding, task_id=task_id,
            daily_scope_task=daily_scope_task,
        ):
            self._sync_research_feedback()
            if daily_scope_task is not None:
                from aq_next.daily_scope_source import assert_daily_scope_research_input

                assert_daily_scope_research_input(
                    self, task=daily_scope_task, snapshot=snapshot, symbols=symbols,
                )
            return super().research_snapshot(
                snapshot, task_id=task_id, expires_at=expires_at, symbols=symbols, mode=mode,
                bounded_not_before=bounded_not_before, bounded_not_after=bounded_not_after,
                preset_activation_binding=preset_activation_binding,
                recovery_context=recovery_context,
                personal_research_application=personal_research_application,
            )


__all__ = [
    "ApplicationRuntime", "ApplicationRuntimeError", "ResearchProvenance",
    "RuntimeResearchResult", "ShadowResearchRuntime",
]
