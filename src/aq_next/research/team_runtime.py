"""Runtime-only binding helpers for the paper research-team @2 path.

This module joins the existing Runtime, PaperSessionStore, TeamRecordStore and
ResearchTeamRunner.  It does not create a model host, scheduler or execution
ledger.  The factory and clock callable are trusted capabilities injected by
the existing resource owner.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import re
from typing import Any, Callable, Mapping, Protocol

from aq_next.contracts import digest
from aq_next.persistence.ledger import ClockReading
from aq_next.research.decision_pipeline import ResearchTask, research_task_payload
from aq_next.research.team import (
    MODEL,
    MODEL_ROLE_IDS,
    ROLE_SPEC_VERSION,
    model_roles_for_strategy,
    RUN_COMPLETED,
    STATUS_COMPLETED,
    ResearchTeamError,
    ResearchTeamRunner,
    PERSONAL_LIMITED_SYNTHESIS_SCHEMA,
    research_team_v2_prompt,
    validate_personal_limited_synthesis,
    validate_next_research,
)
from aq_next.research.team_binding import (
    BINDING_SCHEMA_ID,
    BINDING_SCHEMA_ID_V3,
    CAPACITY_PREFLIGHT_SCHEMA_ID,
    TeamBindingError,
    expected_role_wire_body,
    validate_team_binding,
)
from aq_next.research.team_records import TeamRecordStore


_SHA256_LOWER = re.compile(r"^[0-9a-f]{64}$")


class PaperTeamRuntimeError(ValueError):
    """Stable failure while binding or recovering a paper team run."""


@dataclass(frozen=True)
class PaperTeamRunContext:
    """One task's immutable @2 binding and the trusted capabilities that use it."""

    binding: Mapping[str, Any]
    runner: ResearchTeamRunner
    record_store: TeamRecordStore
    binding_reading: ClockReading
    clock_reading: Callable[[], ClockReading]
    cleanup_owner: Any | None = None


class PaperTeamRunnerFactory(Protocol):
    """Trusted per-task constructor supplied by the configured resource owner."""

    def prepare(
        self,
        task: ResearchTask,
        evidence: dict,
        evidence_refs: tuple[str, ...],
        *,
        trusted_runtime_identity: Mapping[str, str],
        model_grant_identity: tuple[str, int, str, Any],
    ) -> PaperTeamRunContext: ...


def trusted_runtime_identity(session_meta: Mapping[str, Any]) -> dict[str, str]:
    """Derive public team-binding identities only from verified Runtime state."""
    try:
        account_id = session_meta["account_id"]
        profile_binding = session_meta["profile_binding"]
        session_id = session_meta["session_id"]
        configuration_digest = session_meta["configuration_digest"]
    except (KeyError, TypeError) as exc:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_SESSION_IDENTITY_MISSING") from exc
    if any(not isinstance(value, str) or not value for value in (
        account_id, profile_binding, session_id, configuration_digest,
    )):
        raise PaperTeamRuntimeError("TEAM_RUNTIME_SESSION_IDENTITY_INVALID")
    identity_digest = digest({
        "account_id": account_id,
        "profile_binding": profile_binding,
        "session_id": session_id,
        "configuration_digest": configuration_digest,
    })
    return {
        "account_id": account_id,
        "profile_id": "paper-profile:" + profile_binding,
        "account_profile_binding_id": "paper-account-profile:" + identity_digest,
    }


def expected_team_run_id(task: ResearchTask) -> str:
    return "TEAMRUN2-" + digest({
        "task_id": task.task_id,
        "snapshot_ref": task.snapshot_id,
        "strategy_version": task.strategy_version,
        "role_spec_version": ROLE_SPEC_VERSION,
    })[:24]


def require_profile_team_store(store: Any, profile_dir: str) -> TeamRecordStore:
    """Require the original profile-owned TeamRecordStore object and file."""
    from pathlib import Path

    profile = Path(profile_dir).resolve()
    if type(store) is not TeamRecordStore:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_STORE_INVALID")
    expected = (profile / "research-team-records.sqlite3").resolve()
    if store.path.resolve() != expected:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_STORE_PROFILE_MISMATCH")
    return store


def _instant(value: Any) -> datetime:
    if not isinstance(value, str):
        raise PaperTeamRuntimeError("TEAM_RUNTIME_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_TIME_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_TIME_INVALID")
    return parsed


def _fail() -> None:
    raise PaperTeamRuntimeError("TEAM_RUNTIME_JOURNAL_MISMATCH")


def inspect_limited_team_run(
    record_store: TeamRecordStore,
    *,
    team_run_id: str,
    expected_task_id: str,
    runtime_identity: Mapping[str, str] | None = None,
    expected_snapshot_ref: str | None = None,
    expected_snapshot_hash: str | None = None,
    task: ResearchTask | None = None,
) -> dict[str, Any]:
    """Read one saved limited analysis through the original account store.

    This works after reopening the same profile, reads only this run's indexed
    rows, and grants no execution or source freshness authority. Standalone
    backup copies still use their existing cold-copy inspection contract.
    """
    invalid = "TEAM_LIMITED_RECORD_INVALID"
    if type(record_store) is not TeamRecordStore:
        raise PaperTeamRuntimeError(invalid)
    try:
        run = record_store.get_run(team_run_id)
        raw_binding = record_store.get_binding(team_run_id)
        if not isinstance(run, dict) or not isinstance(raw_binding, dict):
            raise ValueError("missing limited run or binding")
        binding = validate_team_binding(raw_binding)
        if (
            run.get("record_schema") != "AQN-TEAM-RUN-RECORD/2"
            or run.get("status") != "LIMITED_ANALYSIS"
            or run.get("mode") != "PAPER"
            or run.get("role_spec_version") != ROLE_SPEC_VERSION
            or run.get("run_id") != team_run_id
            or run.get("task_id") != expected_task_id
            or binding.get("run_id") != team_run_id
            or binding.get("task_id") != expected_task_id
            or binding.get("snapshot_id") != run.get("snapshot_ref")
            or binding.get("snapshot_hash") != run.get("snapshot_hash")
            or binding.get("strategy_version") != run.get("strategy_version")
            or binding.get("binding_hash") != run.get("team_binding_hash")
            or run.get("result_id") is not None
            or run.get("intent_actions") != []
            or run.get("role_order") != ["evidence_service", *MODEL_ROLE_IDS]
            or not isinstance(run.get("limitations"), list) or not run["limitations"]
            or any(not isinstance(item, str) or not item for item in run["limitations"])
        ):
            raise ValueError("limited run identity mismatch")
        expected_run_id = "TEAMRUN2-" + digest({
            "task_id": expected_task_id, "snapshot_ref": run["snapshot_ref"],
            "strategy_version": run["strategy_version"], "role_spec_version": ROLE_SPEC_VERSION,
        })[:24]
        if team_run_id != expected_run_id:
            raise ValueError("limited run id mismatch")
        if not (_instant(binding["created_at"]) <= _instant(run["created_at"])
                <= _instant(run["completed_at"]) < _instant(binding["expires_at"])):
            raise ValueError("limited run time mismatch")
        if ((expected_snapshot_ref is not None and run["snapshot_ref"] != expected_snapshot_ref)
                or (expected_snapshot_hash is not None and run["snapshot_hash"] != expected_snapshot_hash)):
            raise ValueError("limited snapshot mismatch")
        if runtime_identity is not None and any(
            binding.get(key) != runtime_identity[key]
            for key in ("account_id", "profile_id", "account_profile_binding_id")
        ):
            raise ValueError("limited account mismatch")
        roles = record_store.list_roles(team_run_id)
        by_role = {row.get("role_id"): row for row in roles}
        if len(roles) != 6 or set(by_role) != {"evidence_service", *MODEL_ROLE_IDS}:
            raise ValueError("limited role inventory mismatch")
        synthesis = by_role["synthesizer"].get("conclusion")
        personal_synthesis = isinstance(synthesis, dict) and synthesis.get("schema_id") == PERSONAL_LIMITED_SYNTHESIS_SCHEMA
        for role_id, row in by_role.items():
            if (
                row.get("run_id") != team_run_id or row.get("task_id") != expected_task_id
                or row.get("snapshot_hash") != run["snapshot_hash"]
                or row.get("team_binding_hash") != binding["binding_hash"]
                or row.get("record_schema") != "AQN-TEAM-ROLE-RECORD/2"
                or row.get("status") != ("BLOCKED" if role_id == "synthesizer" and not personal_synthesis else "LIMITED_ANALYSIS")
                or row.get("role_kind") != ("PROGRAM_SERVICE" if role_id == "evidence_service" else MODEL)
            ):
                raise ValueError("limited role identity mismatch")
        service = by_role["evidence_service"].get("conclusion")
        if not isinstance(service, dict) or not isinstance(service.get("checklists"), list):
            raise ValueError("limited evidence scope missing")
        instruments = tuple(row["instrument_id"] for row in service["checklists"])
        if (not instruments or len(set(instruments)) != len(instruments)
                or any(not isinstance(symbol, str) or not symbol for symbol in instruments)):
            raise ValueError("limited evidence scope invalid")
        unavailable = service.get("unavailable")
        if (not isinstance(unavailable, list) or not unavailable
                or any(not isinstance(row, dict) or set(row) != {"instrument_id", "kind"}
                       or row["instrument_id"] not in instruments
                       or row["kind"] not in {"MARKET", "FINANCIAL", "NEWS_ANNOUNCEMENT", "POSITION_STATE"}
                       for row in unavailable)):
            raise ValueError("limited gaps missing")
        if task is not None and (
            type(task) is not ResearchTask or task.task_id != expected_task_id
            or task.instrument_ids != instruments or expected_team_run_id(task) != team_run_id
            or binding["task_payload_digest"] != digest(research_task_payload(task))
        ):
            raise ValueError("limited task scope mismatch")
        requests = record_store.list_requests(team_run_id)
        calls_by_role = {role_id: 0 for role_id in MODEL_ROLE_IDS}
        for entry in requests:
            request, result = entry.get("request"), entry.get("result")
            if (not isinstance(request, dict) or not isinstance(result, dict)
                    or request.get("run_id") != team_run_id or request.get("task_id") != expected_task_id
                    or request.get("binding_hash") != binding["binding_hash"]
                    or request.get("role_id") not in (MODEL_ROLE_IDS if personal_synthesis else MODEL_ROLE_IDS[:-1])
                    or result.get("status") != "SUCCEEDED"):
                raise ValueError("limited request mismatch")
            calls_by_role[request["role_id"]] += len(entry["attempts"])
        for role_id in MODEL_ROLE_IDS:
            if by_role[role_id].get("usage", {}).get("calls") != calls_by_role[role_id]:
                raise ValueError("limited role calls mismatch")
        if personal_synthesis:
            from aq_next.data.personal_research_policy import validate_personal_research_model_route

            _verify_five_role_request_journal(
                record_store, binding=binding, task_id=expected_task_id, instrument_ids=instruments,
                run=run, by_role={role: by_role[role] for role in MODEL_ROLE_IDS},
            )
            for role in binding["roles"]:
                for route in (role["primary"], *role["fallbacks"]):
                    validate_personal_research_model_route(route, execution_mode="PAPER")
            synthesis_journal = next(row for row in requests if row["request"]["role_id"] == "synthesizer")
            request = synthesis_journal["request"]
            messages = request["messages"]
            if (len(messages) != 2 or messages[0] != {"role": "system", "content":
                    research_team_v2_prompt("synthesizer", limited_synthesis=True)}):
                raise ValueError("limited synthesis prompt differs")
            prompt_binding = json.loads(messages[1]["content"].split("\nEvidence:\n", 1)[0])
            role_binding = next(row for row in binding["roles"] if row["role_id"] == "synthesizer")
            if (role_binding["prompt_digest"] != digest(messages[0]["content"])
                    or role_binding["response_schema_digest"] != digest(request["response_format"])
                    or prompt_binding["unavailable"] != unavailable
                    or prompt_binding["execution_authority"] is not False):
                raise ValueError("limited synthesis input differs")
            parsed = validate_personal_limited_synthesis(
                json.loads(synthesis_journal["result"]["response_content"]), task_id=expected_task_id,
                snapshot_id=run["snapshot_ref"], strategy_version=run["strategy_version"],
                unavailable=unavailable, evidence_refs=prompt_binding["evidence_refs"],
            )
            if (synthesis != parsed or by_role["synthesizer"]["evidence_refs"] != parsed["evidence_refs"]
                    or run.get("next_research") != parsed["next_research"]):
                raise ValueError("limited synthesis receipt differs")
        elif synthesis is not None:
            raise ValueError("limited synthesis cannot have a decision")
        return {
            "status": "LIMITED_ANALYSIS", "run_id": team_run_id, "task_id": expected_task_id,
            "snapshot_ref": run["snapshot_ref"], "snapshot_hash": run["snapshot_hash"],
            "team_binding_hash": binding["binding_hash"], "instrument_ids": instruments,
            "unavailable": unavailable, "limitations": list(run["limitations"]),
            "created_at": run["created_at"], "completed_at": run["completed_at"],
            "execution_authority": False,
            **({"synthesis": synthesis, "next_research": synthesis["next_research"]} if personal_synthesis else {}),
        }
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise PaperTeamRuntimeError(invalid) from exc


def inspect_failed_team_run(
    record_store: TeamRecordStore,
    *,
    team_run_id: str,
    expected_task_id: str,
    expected_error: str,
    runtime_identity: Mapping[str, str] | None = None,
    expected_snapshot_ref: str | None = None,
    expected_snapshot_hash: str | None = None,
    task: ResearchTask | None = None,
) -> dict[str, Any]:
    """Identify one original failed @2 run without granting result authority.

    The original indexed readers verify the stored payload hashes and binding.
    Their permission and integrity errors remain unchanged. Failure can happen
    before a role is appended, so this reader does not require a complete team
    inventory, completion timestamp, or a successful request journal.
    """
    invalid = "TEAM_FAILED_RECORD_INVALID"
    if type(record_store) is not TeamRecordStore:
        raise PaperTeamRuntimeError(invalid)
    run = record_store.get_run(team_run_id)
    binding = record_store.get_binding(team_run_id)
    try:
        if not isinstance(run, dict) or not isinstance(binding, dict):
            raise ValueError("missing failed run or binding")
        binding = validate_team_binding(binding)
        blocked_errors = {
            "TEAM_ROLE_BLOCKED", "TEAM_ROLE_CAPACITY_UNAVAILABLE",
            "TEAM_REQUIRED_EVIDENCE_UNAVAILABLE",
        }
        if (
            not isinstance(expected_error, str)
            or re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", expected_error) is None
            or run.get("record_schema") != "AQN-TEAM-RUN-RECORD/2"
            or run.get("status") != ("BLOCKED" if expected_error in blocked_errors else "FAILED")
            or run.get("error") != expected_error
            or run.get("mode") != "PAPER"
            or run.get("role_spec_version") != ROLE_SPEC_VERSION
            or run.get("run_id") != team_run_id
            or run.get("task_id") != expected_task_id
            or binding.get("run_id") != team_run_id
            or binding.get("task_id") != expected_task_id
            or binding.get("snapshot_id") != run.get("snapshot_ref")
            or binding.get("snapshot_hash") != run.get("snapshot_hash")
            or binding.get("strategy_version") != run.get("strategy_version")
            or binding.get("binding_hash") != run.get("team_binding_hash")
            or run.get("result_id") is not None
            or run.get("intent_actions") != []
            or run.get("completed_at") is not None
        ):
            raise ValueError("failed run identity mismatch")
        role_order = run.get("role_order")
        complete_order = ["evidence_service", *model_roles_for_strategy(binding["strategy_version"])]
        # The @2 try block begins with the evidence-service write. A failed
        # run records only roles appended before the failure; synthesis has
        # no later failing operation inside that block once it is appended.
        if (not isinstance(role_order, list) or len(role_order) >= len(complete_order)
                or role_order != complete_order[:len(role_order)]):
            raise ValueError("failed role order mismatch")
        expected_run_id = "TEAMRUN2-" + digest({
            "task_id": expected_task_id, "snapshot_ref": run["snapshot_ref"],
            "strategy_version": run["strategy_version"], "role_spec_version": ROLE_SPEC_VERSION,
        })[:24]
        if (team_run_id != expected_run_id
                or not _instant(binding["created_at"]) <= _instant(run["created_at"]) < _instant(binding["expires_at"])):
            raise ValueError("failed run id or time mismatch")
        if ((expected_snapshot_ref is not None and run["snapshot_ref"] != expected_snapshot_ref)
                or (expected_snapshot_hash is not None and run["snapshot_hash"] != expected_snapshot_hash)):
            raise ValueError("failed snapshot mismatch")
        if runtime_identity is not None and any(
            binding.get(key) != runtime_identity[key]
            for key in ("account_id", "profile_id", "account_profile_binding_id")
        ):
            raise ValueError("failed account mismatch")
        if task is not None and (
            type(task) is not ResearchTask or task.decision_schema_version != 2
            or task.task_id != expected_task_id or task.snapshot_id != run["snapshot_ref"]
            or task.strategy_version != run["strategy_version"] or task.data_origin != run.get("data_origin")
            or expected_team_run_id(task) != team_run_id
            or binding["task_payload_digest"] != digest(research_task_payload(task))
            or not _instant(task.created_at) <= _instant(binding["created_at"])
            or _instant(task.expires_at) != _instant(binding["expires_at"])
        ):
            raise ValueError("failed task scope mismatch")
        return {
            "team_run_id": team_run_id, "task_id": expected_task_id,
            "team_binding_hash": binding["binding_hash"], "snapshot_id": run["snapshot_ref"],
            "snapshot_hash": run["snapshot_hash"], "status": run["status"], "error": run["error"],
        }
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise PaperTeamRuntimeError(invalid) from exc


def verify_completed_team_run(
    record_store: TeamRecordStore,
    *,
    task: ResearchTask,
    result_id: str,
    team_run_id: str,
    binding_hash: str,
    snapshot_hash: str,
    runtime_identity: Mapping[str, str],
    expected_created_at: str | None = None,
    intents: tuple[Any, ...] | None = None,
    preset_activation_binding: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify a completed @2 run through the exact live Team owner."""
    if type(record_store) is not TeamRecordStore:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_JOURNAL_MISMATCH")
    return _verify_completed_team_run_record_reader(
        record_store,
        task=task,
        result_id=result_id,
        team_run_id=team_run_id,
        binding_hash=binding_hash,
        snapshot_hash=snapshot_hash,
        runtime_identity=runtime_identity,
        expected_created_at=expected_created_at,
        intents=intents,
        preset_activation_binding=preset_activation_binding,
    )


def verify_completed_team_run_cold_records(
    cold_records: Any,
    *,
    task: ResearchTask,
    result_id: str,
    team_run_id: str,
    binding_hash: str,
    snapshot_hash: str,
    runtime_identity: Mapping[str, str],
    expected_created_at: str | None = None,
    intents: tuple[Any, ...] | None = None,
    preset_activation_binding: Mapping[str, Any] | None = None,
) -> Mapping[str, Any]:
    """Apply the live completed-run validator to owner-sealed cold rows.

    The cold row object must have been issued by the original TeamRecordStore
    decoder for a consolidated immutable stage copy. This is a read-only
    recovery check; it cannot create runtime or trading authority.
    """
    if not TeamRecordStore.owns_completed_cold_records(cold_records):
        raise PaperTeamRuntimeError("TEAM_RUNTIME_COLD_RECORDS_NOT_ISSUED")
    if cold_records.team_run_id != team_run_id:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_COLD_RECORDS_BINDING_MISMATCH")

    class _SealedColdRunReader:
        def get_binding(self, requested_run_id):
            if requested_run_id != team_run_id:
                return None
            return cold_records.binding

        def list_runs(self):
            return [cold_records.run]

        def list_roles(self, requested_run_id):
            if requested_run_id != team_run_id:
                return []
            return list(cold_records.roles)

        def list_requests(self, requested_run_id):
            if requested_run_id != team_run_id:
                return []
            return list(cold_records.requests)

    return _verify_completed_team_run_record_reader(
        _SealedColdRunReader(),
        task=task,
        result_id=result_id,
        team_run_id=team_run_id,
        binding_hash=binding_hash,
        snapshot_hash=snapshot_hash,
        runtime_identity=runtime_identity,
        expected_created_at=expected_created_at,
        intents=intents,
        preset_activation_binding=preset_activation_binding,
    )


def _verify_completed_team_run_record_reader(
    record_store: Any,
    *,
    task: ResearchTask,
    result_id: str,
    team_run_id: str,
    binding_hash: str,
    snapshot_hash: str,
    runtime_identity: Mapping[str, str],
    expected_created_at: str | None = None,
    intents: tuple[Any, ...] | None = None,
    preset_activation_binding: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify @2's durable run, five role outputs and every selected request.

    The run must already name the immutable Runtime result id. Recovery uses
    the same read-only verifier and never dispatches an unfinished request.
    """
    try:
        if task.decision_schema_version != 2:
            _fail()
        if team_run_id != expected_team_run_id(task):
            _fail()
        model_roles_for_task = model_roles_for_strategy(task.strategy_version)
        binding = record_store.get_binding(team_run_id)
        if not isinstance(binding, dict):
            _fail()
        binding = validate_team_binding(binding)
        task_start = _instant(task.created_at)
        task_expiry = _instant(task.expires_at)
        binding_start = _instant(binding.get("created_at"))
        binding_expiry = _instant(binding.get("expires_at"))
        expected_identity = {
            name: runtime_identity[name]
            for name in ("account_id", "profile_id", "account_profile_binding_id")
        }
        if any(binding.get(name) != expected for name, expected in expected_identity.items()):
            _fail()
        if (
            binding.get("schema_id") != (
                BINDING_SCHEMA_ID_V3 if preset_activation_binding is not None
                else BINDING_SCHEMA_ID
            )
            or binding.get("run_id") != team_run_id
            or binding.get("task_id") != task.task_id
            or binding.get("task_payload_digest") != digest(research_task_payload(task))
            or binding.get("snapshot_id") != task.snapshot_id
            or binding.get("snapshot_hash") != snapshot_hash
            or binding.get("strategy_version") != task.strategy_version
            or binding_expiry != task_expiry
            or binding.get("expires_at") != task.expires_at
            or not task_start <= binding_start < task_expiry
            or binding.get("role_spec_version") != ROLE_SPEC_VERSION
            or binding.get("binding_hash") != binding_hash
        ):
            _fail()
        if preset_activation_binding is not None:
            preset_ref = preset_activation_binding.get("preset_ref")
            if (
                not isinstance(preset_ref, Mapping)
                or binding.get("scheduler_task_key") != task.task_id
                or binding.get("activation_task_key")
                != preset_activation_binding.get("activation_task_key")
                or binding.get("activation_generation")
                != preset_activation_binding.get("activation_generation")
                or binding.get("preset_id") != preset_ref.get("preset_id")
                or binding.get("preset_version") != str(preset_ref.get("version"))
                or binding.get("preset_digest") != preset_activation_binding.get("preset_digest")
                or binding.get("configuration_digest")
                != preset_activation_binding.get("configuration_digest")
                or binding.get("qualification_report_digest")
                != preset_activation_binding.get("qualification_report_digest")
                or binding.get("request_digest") != preset_activation_binding.get("request_digest")
            ):
                _fail()
        elif binding.get("schema_id") == BINDING_SCHEMA_ID_V3:
            _fail()

        runs = [item for item in record_store.list_runs() if item.get("run_id") == team_run_id]
        if len(runs) != 1:
            _fail()
        run = runs[0]
        run_created = _instant(run.get("created_at"))
        if (
            run.get("task_id") != task.task_id
            or run.get("snapshot_ref") != task.snapshot_id
            or run.get("snapshot_hash") != snapshot_hash
            or run.get("strategy_version") != task.strategy_version
            or run.get("role_spec_version") != ROLE_SPEC_VERSION
            or run.get("status") != RUN_COMPLETED
            or run.get("team_binding_hash") != binding_hash
            or not _instant(binding.get("created_at")) <= run_created < _instant(binding.get("expires_at"))
            or (expected_created_at is not None and run.get("created_at") != expected_created_at)
            or not isinstance(result_id, str)
            or not result_id
            or run.get("result_id") != result_id
            or run.get("role_order") != ["evidence_service", *model_roles_for_task]
        ):
            _fail()
        if intents is not None:
            expected_actions = [
                {
                    "instrument_id": intent.instrument_id,
                    "action": intent.action,
                    "target_weight_bps": intent.target_weight_bps,
                }
                for intent in intents
            ]
            if run.get("intent_actions") != expected_actions:
                _fail()

        roles = record_store.list_roles(team_run_id)
        if len(roles) != len(model_roles_for_task) + 1:
            _fail()
        model_roles = [item for item in roles if item.get("role_id") in model_roles_for_task]
        by_role = {item.get("role_id"): item for item in model_roles}
        if len(model_roles) != len(model_roles_for_task) or set(by_role) != set(model_roles_for_task):
            _fail()
        service_rows = [item for item in roles if item.get("role_id") == "evidence_service"]
        if (len(service_rows) != 1 or service_rows[0].get("role_kind") != "PROGRAM_SERVICE"
                or service_rows[0].get("status") != STATUS_COMPLETED
                or service_rows[0].get("team_binding_hash") != binding_hash):
            _fail()
        for role_id in model_roles_for_task:
            row = by_role[role_id]
            if (
                row.get("run_id") != team_run_id
                or row.get("task_id") != task.task_id
                or row.get("role_kind") != MODEL
                or row.get("status") != STATUS_COMPLETED
                or row.get("team_binding_hash") != binding_hash
                or not isinstance(row.get("conclusion"), Mapping)
                or type(row.get("usage", {}).get("calls")) is not int
            ):
                _fail()

        requests = _verify_five_role_request_journal(
            record_store, binding=binding, task_id=task.task_id, instrument_ids=task.instrument_ids,
            run=run, by_role=by_role,
        )
        suggestion = run.get("next_research")
        synthesis_suggestion = by_role["synthesizer"]["conclusion"].get("next_research")
        synthesis_request = next(
            entry for entry in requests if entry["request"]["role_id"] == "synthesizer"
        )
        response_suggestion = json.loads(synthesis_request["result"]["response_content"]).get("next_research")
        if suggestion is not None:
            try:
                suggestion = validate_next_research(suggestion)
                response_suggestion = validate_next_research(response_suggestion)
            except ResearchTeamError:
                _fail()
        if suggestion != synthesis_suggestion or suggestion != response_suggestion:
            _fail()
        return run
    except PaperTeamRuntimeError:
        raise
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise PaperTeamRuntimeError("TEAM_RUNTIME_JOURNAL_MISMATCH") from exc


def _verify_five_role_request_journal(
    record_store, *, binding, task_id, instrument_ids, run, by_role,
):
    """Verify the original receipts, routes, wire bodies and usage for every bound role."""
    team_run_id, binding_hash = binding["run_id"], binding["binding_hash"]
    model_roles = model_roles_for_strategy(binding["strategy_version"])
    expected_requests: dict[str, str] = {}
    for role_id in model_roles:
        instruments = instrument_ids if role_id != "synthesizer" else ("portfolio",)
        for instrument_id in instruments:
            request_id = (
                f"team:{task_id}:{role_id}:{instrument_id}:{binding_hash}"
            )
            expected_requests[request_id] = role_id
    requests = record_store.list_requests(team_run_id)
    actual_ids = {
        item.get("request", {}).get("request_id")
        for item in requests if isinstance(item, Mapping)
    }
    if actual_ids != set(expected_requests) or len(requests) != len(expected_requests):
        _fail()
    request_ids_by_role: dict[str, set[str]] = {role_id: set() for role_id in model_roles}
    expected_calls_by_role: dict[str, int] = {role_id: 0 for role_id in model_roles}
    for entry in requests:
        request = entry.get("request")
        terminal = entry.get("result")
        attempts = entry.get("attempts")
        if not isinstance(request, Mapping) or not isinstance(terminal, Mapping):
            _fail()
        request_id = request.get("request_id")
        if (
            request.get("run_id") != team_run_id
            or request.get("task_id") != task_id
            or request.get("binding_hash") != binding_hash
            or request.get("role_id") != expected_requests.get(request_id)
            or request.get("status") != "PREFLIGHTED"
            or terminal.get("status") != "SUCCEEDED"
            or terminal.get("request_id") != request_id
            or terminal.get("run_id") != team_run_id
            or terminal.get("task_id") != task_id
            or terminal.get("binding_hash") != binding_hash
            or not isinstance(attempts, (tuple, list))
            or not attempts
        ):
            _fail()
        messages = request.get("messages")
        response_format = request.get("response_format")
        preflight = request.get("preflight")
        role_binding = next(row for row in binding["roles"] if row.get("role_id") == request.get("role_id"))
        routes = [role_binding["primary"], *role_binding["fallbacks"]]
        preflight_routes = preflight.get("routes") if isinstance(preflight, Mapping) else None
        if (
            not isinstance(messages, list)
            or not isinstance(response_format, Mapping)
            or request.get("input_digest") != digest({"messages": messages, "response_format": response_format})
            or not isinstance(preflight, Mapping)
            or preflight.get("schema_id") != CAPACITY_PREFLIGHT_SCHEMA_ID
            or preflight.get("binding_hash") != binding_hash
            or preflight.get("role_id") != request.get("role_id")
            or preflight.get("request_id") != request_id
            or preflight.get("input_digest") != request.get("input_digest")
            or not isinstance(preflight_routes, (tuple, list))
            or len(preflight_routes) != len(routes)
        ):
            _fail()
        selected_id = terminal.get("selected_attempt_id")
        selected = None
        previous_route_index = -1
        seen_attempt_ids: set[str] = set()
        for attempt in attempts:
            if not isinstance(attempt, Mapping):
                _fail()
            start, outcome = attempt.get("start"), attempt.get("result")
            if not isinstance(start, Mapping) or not isinstance(outcome, Mapping):
                _fail()
            route_index = start.get("route_index")
            role = next((row for row in binding["roles"] if row.get("role_id") == request.get("role_id")), None)
            routes = ([role["primary"], *role["fallbacks"]] if isinstance(role, Mapping) else [])
            if (type(route_index) is not int or not 0 <= route_index < len(routes)
                    or route_index <= previous_route_index
                    or (previous_route_index < 0 and route_index != 0)):
                _fail()
            if any(
                not isinstance(preflight_routes[index], Mapping)
                or preflight_routes[index].get("status") in {"QUALIFIED", "BOUNDED"}
                for index in range(previous_route_index + 1, route_index)
            ):
                # An admitted route cannot be skipped before a later
                # fallback; a rejected route may be omitted safely.
                _fail()
            route = routes[route_index]
            preflight_route = preflight_routes[route_index]
            if (
                not isinstance(preflight_route, Mapping)
                or preflight_route.get("route_index") != route_index
                or preflight_route.get("route_digest") != digest(route)
                or preflight_route.get("status") not in {"QUALIFIED", "BOUNDED"}
                or start.get("record_schema") not in {
                    "AQN-TEAM-ROLE-ATTEMPT-START/2", "AQN-TEAM-ROLE-ATTEMPT-START/3",
                }
                or start.get("attempt_id") != outcome.get("attempt_id")
                or not isinstance(start.get("attempt_id"), str)
                or start.get("attempt_id") in seen_attempt_ids
                or start.get("request_id") != request_id
                or start.get("run_id") != team_run_id
                or start.get("task_id") != task_id
                or start.get("binding_hash") != binding_hash
                or start.get("role_id") != request.get("role_id")
                or start.get("route_digest") != digest(route)
                or start.get("provider_id") != route.get("provider_id")
                or start.get("requested_model_id") != route.get("requested_model_id")
                or not _SHA256_LOWER.fullmatch(str(start.get("budget_request_identity_hash", "")))
            ):
                _fail()
            if (
                outcome.get("request_id") != request_id
                or outcome.get("run_id") != team_run_id
                or outcome.get("task_id") != task_id
                or outcome.get("binding_hash") != binding_hash
                or outcome.get("role_id") != request.get("role_id")
                or outcome.get("route_index") != route_index
                or outcome.get("route_digest") != start.get("route_digest")
                or outcome.get("status") not in {"FAILED", "INDETERMINATE", "SUCCEEDED"}
            ):
                _fail()
            if start.get("attempt_id") != selected_id and outcome.get("status") == "SUCCEEDED":
                _fail()
            wire_body = start.get("wire_body")
            if not isinstance(wire_body, Mapping):
                _fail()
            try:
                wire_bytes = json.dumps(
                    wire_body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
                ).encode("utf-8")
            except (TypeError, ValueError):
                _fail()
            if hashlib.sha256(wire_bytes).hexdigest() != start.get("body_digest"):
                _fail()
            if not _wire_body_matches_request(
                wire_body, request, route, start.get("record_schema"),
            ):
                _fail()
            if start.get("attempt_id") == selected_id:
                if selected is not None or attempt is not attempts[-1]:
                    _fail()
                selected = outcome
            seen_attempt_ids.add(start["attempt_id"])
            previous_route_index = route_index
        if (
            selected is None
            or selected.get("status") != "SUCCEEDED"
            or selected.get("response_content") != terminal.get("response_content")
            or selected.get("response_digest") != terminal.get("response_digest")
            or not isinstance(terminal.get("response_content"), str)
            or terminal.get("response_digest") != digest(terminal.get("response_content"))
        ):
            _fail()
        role_id = str(request.get("role_id"))
        request_ids_by_role[role_id].add(request_id)
        expected_calls_by_role[role_id] += len(attempts)

    total_calls = sum(expected_calls_by_role.values())
    if (
        run.get("total_usage", {}).get("calls") != total_calls
        or run.get("total_usage", {}).get("receipts") != len(requests)
        or set(run.get("total_usage", {}).get("request_ids", ())) != set(expected_requests)
    ):
        _fail()
    for role_id, role_record in by_role.items():
        usage = role_record.get("usage")
        if (
            not isinstance(usage, Mapping)
            or usage.get("calls") != expected_calls_by_role[role_id]
            or usage.get("receipts") != len(request_ids_by_role[role_id])
            or set(usage.get("request_ids", ())) != request_ids_by_role[role_id]
        ):
            _fail()
    return requests


def _wire_body_matches_request(
    wire_body: Mapping[str, Any], request: Mapping[str, Any], route: Mapping[str, Any], schema: str,
) -> bool:
    """Check immutable START bytes against the saved logical request/route."""
    if schema == "AQN-TEAM-ROLE-ATTEMPT-START/3":
        try:
            return dict(wire_body) == expected_role_wire_body(
                route, request.get("messages"), request.get("response_format"),
            )
        except (TeamBindingError, KeyError, TypeError, ValueError):
            return False
    if schema != "AQN-TEAM-ROLE-ATTEMPT-START/2":
        return False
    if wire_body.get("model") != route.get("requested_model_id"):
        return False
    capacity = route.get("capacity")
    if not isinstance(capacity, Mapping):
        return False
    options = route.get("request_options")
    if not isinstance(options, Mapping):
        return False
    protocol = route.get("protocol")
    response_format = request.get("response_format")
    messages = request.get("messages")
    if not isinstance(messages, list) or not isinstance(response_format, Mapping):
        return False
    if protocol == "openai-chat-completions":
        expected = {
            "model": route["requested_model_id"],
            "messages": messages,
            "max_tokens": capacity["output_tokens"],
            **dict(options),
            "response_format": response_format,
        }
    elif protocol == "openai-responses":
        if response_format.get("type") != "json_schema" or not isinstance(response_format.get("json_schema"), Mapping):
            return False
        schema = response_format["json_schema"]
        if set(schema) - {"name", "schema", "strict", "description"} or not {"name", "schema", "strict"}.issubset(schema):
            return False
        text_format = {"type": "json_schema", **dict(schema)}
        expected = {
            "model": route["requested_model_id"],
            "input": messages,
            "max_output_tokens": capacity["output_tokens"],
            "text": {"format": text_format},
        }
        reasoning_effort = options.get("reasoning_effort")
        if reasoning_effort is not None:
            expected["reasoning"] = {"effort": reasoning_effort}
        other_options = set(options) - {"reasoning_effort"}
        if other_options:
            return False
    else:
        return False
    return dict(wire_body) == expected


__all__ = [
    "PaperTeamRunContext",
    "PaperTeamRunnerFactory",
    "PaperTeamRuntimeError",
    "expected_team_run_id",
    "require_profile_team_store",
    "trusted_runtime_identity",
    "inspect_limited_team_run",
    "inspect_failed_team_run",
    "verify_completed_team_run",
    "verify_completed_team_run_cold_records",
]
