from __future__ import annotations

import json
import hashlib
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from aq_next.contracts import digest
from aq_next.providers.budgeted import EvidenceOrigin, ModelCompletion, ModelLocation
from aq_next.research.decision_pipeline import ResearchTask, research_task_payload
from aq_next.research.team import (
    MODEL,
    ROLE_SPEC_VERSION,
    RUN_COMPLETED,
    TEAM_REQUIRED_EVIDENCE_UNAVAILABLE,
    TEAM_ROLE_CAPACITY_UNAVAILABLE,
    TEAM_ROLE_OUTPUT_INVALID,
    TEAM_ROLE_REQUEST_FAILED,
    TEAM_ROLE_REQUEST_INDETERMINATE,
    ResearchTeamError,
    ResearchTeamRunner,
    TeamRoleAttempt,
    TeamRoleCompletion,
    research_team_v2_prompt,
    research_team_v2_response_format,
    research_team_v2_role_digests,
    V2_ROLE_SPECS,
)
from aq_next.research.team_binding import (
    BINDING_SCHEMA_ID,
    CAPACITY_PREFLIGHT_SCHEMA_ID,
    MODEL_ROLE_IDS,
    ROLE_DEPENDENCIES,
    build_team_binding,
)
from aq_next.research.team_records import TeamRecordStore
from aq_next.runtime import ApplicationRuntime


INSTRUMENT = "CN.SH.600000"
NOW = "2026-09-14T18:01:00+08:00"
DONE = "2026-09-14T18:02:00+08:00"
TASK_EXPIRES = "2026-09-15T09:15:00+08:00"


def _evidence(*, with_news: bool = True) -> dict:
    entries = [
        {"evidence_ref": f"instrument:{INSTRUMENT}", "kind": "INSTRUMENT", "instrument_id": INSTRUMENT,
         "value": {"symbol": "600000.SH", "name": "浦发银行", "exchange": "SSE"}},
        {"evidence_ref": f"raw:{INSTRUMENT}", "kind": "RAW_PRICE", "instrument_id": INSTRUMENT,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"research:{INSTRUMENT}", "kind": "RESEARCH_PRICE", "instrument_id": INSTRUMENT,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"calendar:{INSTRUMENT}", "kind": "CALENDAR", "instrument_id": INSTRUMENT,
         "value": {"rows": [{"trade_date": "2026-09-14"}]}},
        {"evidence_ref": f"event:{INSTRUMENT}", "kind": "EQUITY_EVENT", "instrument_id": INSTRUMENT,
         "value": {"status": "NO_EVENT"}},
        {"evidence_ref": f"position:{INSTRUMENT}", "kind": "POSITION_STATE", "instrument_id": INSTRUMENT,
         "value": {"position": "FLAT", "sellable": False}},
        {"evidence_ref": f"financial:{INSTRUMENT}", "kind": "FINANCIAL", "instrument_id": INSTRUMENT,
         "value": {"reports": [{"period_end": "2026-06-30", "available_at": "2026-08-30T18:01:00+08:00",
                                   "fields": {"revenue": "100.00"}}]}},
    ]
    if with_news:
        entries.append({
            "evidence_ref": f"news:{INSTRUMENT}", "kind": "NEWS_ANNOUNCEMENT", "instrument_id": INSTRUMENT,
            "value": {
                "status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": [],
            },
        })
    return {
        "schema": "AQN-RUNTIME-EVIDENCE/0.1", "snapshot_ref": "snapshot:v2:fixture",
        "snapshot_hash": "a" * 64, "knowledge_cutoff": "2026-09-14T18:00:00+08:00",
        "data_origin": "SYNTHETIC", "provider_id": "FIXTURE", "entries": entries,
    }


def _multi_instrument_inputs() -> tuple[dict, ResearchTask, str]:
    evidence = _evidence()
    second = "CN.SZ.000001"
    for entry in list(evidence["entries"]):
        clone = json.loads(json.dumps(entry))
        clone["instrument_id"] = second
        clone["evidence_ref"] = clone["evidence_ref"].replace(INSTRUMENT, second)
        if clone["kind"] == "INSTRUMENT":
            clone["value"] = {"symbol": "000001.SZ", "name": "平安银行", "exchange": "SZSE"}
        evidence["entries"].append(clone)
    task = ResearchTask(
        "task-v2-multi", evidence["snapshot_ref"], "strategy@1", (INSTRUMENT, second),
        tuple(row["evidence_ref"] for row in evidence["entries"]), NOW, TASK_EXPIRES,
        "SYNTHETIC", decision_schema_version=2,
    )
    return evidence, task, second


def _task(evidence: dict) -> ResearchTask:
    return ResearchTask(
        "task-v2", evidence["snapshot_ref"], "strategy@1", (INSTRUMENT,),
        tuple(row["evidence_ref"] for row in evidence["entries"]), NOW, TASK_EXPIRES,
        "SYNTHETIC", decision_schema_version=2,
    )


def _route(*, model_id: str = "source-model@1", connection_digest: str = "1" * 64) -> dict:
    return {
        "provider_id": "provider.fixture", "public_connection_digest": connection_digest,
        "endpoint_identity": "https://fixture.example/v1", "protocol": "openai-chat-completions",
        "deployment": "source-test", "credential_ref": None, "requested_model_id": model_id,
        "request_options": {"reasoning_effort": "medium"},
        "capacity": {
            "context_tokens": 16_000, "output_tokens": 256, "max_input_bytes": 200_000,
            "max_response_bytes": 64_000,
            "capacity_basis": {"kind": "RELIABLE_MANUAL", "source_ref": "fixture-capacity@1",
                               "observed_at": NOW},
            "token_count_method": {"method_id": "fixture-word-counter@1",
                                   "source_ref": "tests/test_research_team_v2_five_roles.py"},
        },
        "timeout_seconds": 30, "concurrency_limit": 1,
    }


def _binding(task: ResearchTask, evidence: dict, *, compact: bool = False) -> dict:
    digests = research_team_v2_role_digests(task, compact=compact)
    roles = []
    for order, role_id in enumerate(MODEL_ROLE_IDS, start=1):
        roles.append({
            "role_id": role_id, "order": order,
            "depends_on": list(ROLE_DEPENDENCIES[role_id]),
            **digests[role_id], "primary": _route(), "fallbacks": [],
        })
    return build_team_binding({
        "schema_id": BINDING_SCHEMA_ID,
        "run_id": ResearchTeamRunner._run_id(task, ROLE_SPEC_VERSION),
        "task_id": task.task_id,
        "task_payload_digest": digest(research_task_payload(task)),
        "snapshot_id": task.snapshot_id,
        "snapshot_hash": evidence["snapshot_hash"],
        "evidence_digest": digest(evidence),
        "account_id": "engineering-paper-account@1",
        "profile_id": "isolated-engineering-profile@1",
        "account_profile_binding_id": "engineering-account-profile@1",
        "strategy_version": task.strategy_version,
        "preset_id": "fixed-configuration@1", "preset_version": "config@1",
        "preset_digest": "b" * 64, "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
        "created_at": NOW, "expires_at": task.expires_at,
        "role_spec_version": ROLE_SPEC_VERSION, "roles": roles,
        "usage_grant": {"grant_id": "same-account-model-grant@1", "version": 1,
                         "account_id": "engineering-paper-account@1"},
    })


def _binding_with_market_fallback(task: ResearchTask, evidence: dict) -> dict:
    value = _binding(task, evidence)
    payload = dict(value)
    payload.pop("binding_hash")
    for role in payload["roles"]:
        if role["role_id"] == "market_analyst":
            role["fallbacks"] = [_route(model_id="backup-model@1", connection_digest="2" * 64)]
    from aq_next.research.team_binding import build_team_binding
    return build_team_binding(payload)


def _messages_binding(messages: list[dict]) -> dict:
    return json.loads(messages[1]["content"].split("\n", 1)[0])


def _response(role_id: str, messages: list[dict], task: ResearchTask) -> str:
    binding = _messages_binding(messages)
    visible_ref = binding["evidence_refs"][0]
    if role_id in {"market_analyst", "fundamental_analyst", "news_announcement_analyst"}:
        return json.dumps({
            "role_id": role_id, "instrument_id": binding["instrument_id"], "direction": "HOLD",
            "rationale": f"{role_id} reviewed the supplied evidence",
            "evidence_refs": [visible_ref], "invalidation_conditions": ["new contrary evidence"],
        })
    if role_id == "counter_reviewer":
        return json.dumps({
            "role_id": role_id, "instrument_id": binding["instrument_id"],
            "items": [{"item_id": "c1", "claim": "evidence may be stale", "category": "STALENESS",
                       "evidence_refs": [visible_ref]}],
            "invalidation_conditions": ["verify source freshness"],
        })
    if role_id == "synthesizer":
        evidence = json.loads(messages[1]["content"].split("\nEvidence:\n", 1)[1])
        ref_for = {
            symbol: next(entry["evidence_ref"] for entry in evidence["entries"]
                         if entry["instrument_id"] == symbol)
            for symbol in binding["instruments"]
        }
        counter_ref_for = {
            symbol: next(item["index"] for item in binding["prior"]["counter_items"]
                         if item["instrument_id"] == symbol)
            for symbol in binding["instruments"]
        }
        return json.dumps({
            "task_id": binding["task_id"], "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [{
                "instrument_id": symbol, "action": "BUY", "rationale": "bounded target allocation",
                "evidence_refs": [ref_for[symbol]], "counter_evidence_refs": [counter_ref_for[symbol]],
                "invalidation_conditions": ["reassess after new evidence"], "target_weight_bps": 2500,
            } for symbol in binding["instruments"]],
        })
    raise AssertionError(role_id)


class SourceRoleRouter:
    """SOURCE-only fake which follows the required preflight/start/result ordering."""

    response = staticmethod(_response)

    def __init__(self, store: TeamRecordStore, *, reject_primary: bool = False,
                 unavailable_preflight: bool = False, fail_role: str | None = None,
                 tamper_completion: str | None = None, fallback_instrument: str | None = None,
                 run_id: str | None = None) -> None:
        self.record_store = store
        self.reject_primary = reject_primary
        self.unavailable_preflight = unavailable_preflight
        self.fail_role = fail_role
        self.tamper_completion = tamper_completion
        self.fallback_instrument = fallback_instrument
        self.run_id = run_id
        self.external_calls: list[str] = []
        self.external_request_ids: list[str] = []

    def preflight(self, role_id: str, request_id: str, messages: list[dict], response_format: dict) -> dict:
        assert request_id not in self.external_request_ids
        request_binding = _messages_binding(messages)
        run_id = request_binding.get("run_id") or self.run_id
        if not run_id:
            # The immutable binding is present in the test's injected store; the runner persists it first.
            run_id = next(item["run_id"] for item in self.record_store.list_bindings())
        bound = self.record_store.get_binding(run_id)
        assert bound is not None
        role = next(row for row in bound["roles"] if row["role_id"] == role_id)
        routes = [role["primary"], *role["fallbacks"]]
        encoded = json.dumps({"messages": messages, "response_format": response_format}, ensure_ascii=False,
                             sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        input_tokens = len(encoded.decode("utf-8").split())
        rows = []
        for index, route in enumerate(routes):
            fits = (route["capacity"]["capacity_basis"]["kind"] != "CONSERVATIVE_UNKNOWN"
                    and len(encoded) <= route["capacity"]["max_input_bytes"]
                    and input_tokens + 256 <= route["capacity"]["context_tokens"])
            rejected = self.reject_primary and index == 0
            rows.append({
                "route_index": index, "route_digest": digest(route),
                "status": "QUALIFIED" if fits and not rejected else "REJECTED",
                "reason": None if fits and not rejected else (
                    "ROUTE_POLICY_REJECTED" if rejected else "TOKEN_CONTEXT_EXCEEDED"
                ),
                "input_bytes": len(encoded), "input_tokens": input_tokens,
                "reserved_output_tokens": route["capacity"]["output_tokens"],
                "context_tokens": route["capacity"]["context_tokens"],
                "max_input_bytes": route["capacity"]["max_input_bytes"],
                "capacity_basis_kind": route["capacity"]["capacity_basis"]["kind"],
                "token_count_method": route["capacity"]["token_count_method"],
            })
        if self.unavailable_preflight:
            raise RuntimeError("do not persist arbitrary callback exception text")
        return {
            "schema_id": CAPACITY_PREFLIGHT_SCHEMA_ID, "binding_hash": bound["binding_hash"],
            "role_id": role_id, "request_id": request_id,
            "input_digest": digest({"messages": messages, "response_format": response_format}),
            "routes": rows,
        }

    def complete_role(self, role_id: str, request_id: str, messages: list[dict], response_format: dict) -> TeamRoleCompletion:
        request_entry = next(
            item for item in self.record_store.list_requests(self.run_id or self.record_store.list_bindings()[0]["run_id"])
            if item["request"]["request_id"] == request_id
        )
        request = request_entry["request"]
        binding = self.record_store.get_binding(request["run_id"])
        role = next(row for row in binding["roles"] if row["role_id"] == role_id)
        routes = [role["primary"], *role["fallbacks"]]
        attempt_history: list[TeamRoleAttempt] = []
        selected_attempt_id: str | None = None
        selected_route: dict | None = None
        selected_content: str | None = None
        selected_output_tokens = 0
        request_binding = _messages_binding(messages)
        request_instruments = request_binding.get("instruments") or (request_binding.get("instrument_id"),)
        task = ResearchTask(
            request_binding["task_id"], request_binding["snapshot_id"],
            binding["strategy_version"], tuple(request_instruments), (), NOW,
            TASK_EXPIRES, "SYNTHETIC", decision_schema_version=2,
        )
        should_fallback = self.fallback_instrument == request.get("instrument_id") and len(routes) > 1
        for index, route in enumerate(routes):
            if request["preflight"]["routes"][index]["status"] != "QUALIFIED":
                break
            route_digest = digest(route)
            attempt_id = f"{request_id}:route:{index}:{route_digest[:16]}"
            wire_body = {
                "model": route["requested_model_id"],
                "messages": messages,
                "max_tokens": route["capacity"]["output_tokens"],
                **route["request_options"],
                "response_format": response_format,
            }
            wire_bytes = json.dumps(wire_body, ensure_ascii=False, sort_keys=True,
                                   separators=(",", ":"), allow_nan=False).encode("utf-8")
            start = {
                "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/2", "attempt_id": attempt_id,
                "request_id": request_id, "run_id": request["run_id"], "task_id": request["task_id"],
                "binding_hash": request["binding_hash"], "role_id": role_id, "route_index": index,
                "route_digest": route_digest, "provider_id": route["provider_id"],
                "requested_model_id": route["requested_model_id"], "wire_body": wire_body,
                "body_digest": hashlib.sha256(wire_bytes).hexdigest(),
                "budget_request_identity_hash": digest({"fixture": "shared-budget-client"}),
                "created_at": NOW,
            }
            if not self.record_store.put_attempt_started_v2_once(start):
                raise RuntimeError("existing durable STARTED attempt suppresses redispatch")
            self.external_calls.append(role_id)
            self.external_request_ids.append(request_id)
            if self.fail_role == role_id or (should_fallback and index == 0):
                fallback_reason = "SOURCE_PRIMARY_FAILURE" if should_fallback else None
                attempt_result = {
                    "record_schema": "AQN-TEAM-ROLE-ATTEMPT-RESULT/1", "attempt_id": attempt_id,
                    "request_id": request_id, "run_id": request["run_id"], "task_id": request["task_id"],
                    "binding_hash": request["binding_hash"], "role_id": role_id, "route_index": index,
                    "route_digest": route_digest, "status": "FAILED", "fallback_reason": fallback_reason,
                    "response_reported_model": None, "response_model_source": "UNKNOWN",
                    "response_model_verified": False, "input_tokens": None, "output_tokens": 0,
                    "reserved_cost": "0.02", "response_content": None, "response_digest": None,
                    "error_code": "SOURCE_PROVIDER_FAILED", "completed_at": DONE,
                }
                self.record_store.put_attempt_result(attempt_result)
                attempt_history.append(TeamRoleAttempt(
                    attempt_id=attempt_id, route_index=index, route_digest=route_digest,
                    provider_id=route["provider_id"], requested_model_id=route["requested_model_id"],
                    status="FAILED", fallback_reason=fallback_reason, response_reported_model=None,
                    response_model_source="UNKNOWN", response_model_verified=False,
                    input_tokens=None, output_tokens=0, reserved_cost="0.02", response_content=None,
                    error_code="SOURCE_PROVIDER_FAILED", created_at=NOW, completed_at=DONE,
                ))
                if should_fallback and index == 0:
                    continue
                self.record_store.put_request_result({
                    "record_schema": "AQN-TEAM-ROLE-RESULT/2", "request_id": request_id,
                    "run_id": request["run_id"], "task_id": request["task_id"],
                    "binding_hash": request["binding_hash"], "role_id": role_id, "status": "FAILED",
                    "selected_attempt_id": None, "response_content": None, "response_digest": None,
                    "error_code": "SOURCE_PROVIDER_FAILED", "completed_at": DONE,
                })
                raise RuntimeError("source provider failed after its durable attempt result")
            attempt_result = {
                "record_schema": "AQN-TEAM-ROLE-ATTEMPT-RESULT/1", "attempt_id": attempt_id,
                "request_id": request_id, "run_id": request["run_id"], "task_id": request["task_id"],
                "binding_hash": request["binding_hash"], "role_id": role_id, "route_index": index,
                "route_digest": route_digest, "status": "SUCCEEDED", "fallback_reason": None,
                "response_reported_model": None, "response_model_source": "UNKNOWN",
                "response_model_verified": False,
                "input_tokens": request["preflight"]["routes"][index]["input_tokens"],
                "output_tokens": 0, "reserved_cost": "0.01", "response_content": None,
                "response_digest": None, "error_code": None, "completed_at": DONE,
            }
            content = self.response(role_id, messages, task)
            output_tokens = max(1, len(content.split()))
            attempt_result.update({
                "output_tokens": output_tokens, "response_content": content,
                "response_digest": digest(content),
            })
            self.record_store.put_attempt_result(attempt_result)
            attempt_history.append(TeamRoleAttempt(
                attempt_id=attempt_id, route_index=index, route_digest=route_digest,
                provider_id=route["provider_id"], requested_model_id=route["requested_model_id"],
                status="SUCCEEDED", fallback_reason=None, response_reported_model=None,
                response_model_source="UNKNOWN", response_model_verified=False,
                input_tokens=attempt_result["input_tokens"], output_tokens=output_tokens,
                reserved_cost="0.01", response_content=content, error_code=None,
                created_at=NOW, completed_at=DONE,
            ))
            selected_attempt_id = attempt_id
            selected_route = route
            selected_content = content
            selected_output_tokens = output_tokens
            self.record_store.put_request_result({
                "record_schema": "AQN-TEAM-ROLE-RESULT/2", "request_id": request_id,
                "run_id": request["run_id"], "task_id": request["task_id"],
                "binding_hash": request["binding_hash"], "role_id": role_id, "status": "SUCCEEDED",
                "selected_attempt_id": attempt_id, "response_content": content,
                "response_digest": digest(content), "error_code": None, "completed_at": DONE,
            })
            break
        if selected_attempt_id is None or selected_route is None or selected_content is None:
            raise RuntimeError("no qualified source route produced a selected receipt")
        receipt = ModelCompletion(
            selected_attempt_id, selected_content, selected_output_tokens, Decimal("0.01"),
            EvidenceOrigin.TEST_SERVER, ModelLocation.REMOTE, selected_route["provider_id"],
            selected_route["requested_model_id"], False,
        )
        completion = TeamRoleCompletion(receipt, tuple(attempt_history), selected_attempt_id, request_id)
        if self.tamper_completion == "logical_request_id":
            return replace(completion, logical_request_id="wrong-logical-id")
        if self.tamper_completion == "receipt_request_id":
            return replace(completion, receipt=replace(receipt, request_id=request_id))
        return completion


def _run(profile: Path, *, with_news: bool = True, reject_primary: bool = False,
         unavailable_preflight: bool = False, fail_role: str | None = None,
         tamper_completion: str | None = None, isolated_profile_lease_factory):
    evidence = _evidence(with_news=with_news)
    task = _task(evidence)
    return _run_inputs(
        profile, evidence, task, _binding(task, evidence), reject_primary=reject_primary,
        unavailable_preflight=unavailable_preflight, fail_role=fail_role,
        tamper_completion=tamper_completion,
    isolated_profile_lease_factory=isolated_profile_lease_factory)


def _run_inputs(profile: Path, evidence: dict, task: ResearchTask, binding: dict, *,
                reject_primary: bool = False, unavailable_preflight: bool = False,
                fail_role: str | None = None, tamper_completion: str | None = None,
                fallback_instrument: str | None = None, local_projection=None, isolated_profile_lease_factory):
    store = TeamRecordStore(profile, profile_lease=isolated_profile_lease_factory(profile))
    router = SourceRoleRouter(store, reject_primary=reject_primary,
                              unavailable_preflight=unavailable_preflight,
                              fail_role=fail_role, tamper_completion=tamper_completion,
                              fallback_instrument=fallback_instrument)
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    result = runner.run(
        task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
        now=NOW, completion_clock=lambda: DONE, local_projection=local_projection,
        team_binding=binding,
    )
    return runner, result, store, router


def test_five_model_roles_are_each_dispatched_and_target_weights_parse(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    runner, result, store, router = _run(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    assert runner.roles == V2_ROLE_SPECS
    assert router.external_calls == list(MODEL_ROLE_IDS)
    assert [row.role_kind for row in runner.roles if row.role_kind == MODEL] == [MODEL] * 5
    assert result.run_record.status == RUN_COMPLETED
    assert result.run_record.role_order == ("evidence_service", *MODEL_ROLE_IDS)
    assert result.team_binding_hash == result.run_record.team_binding_hash
    assert result.total_usage["calls"] == 5
    assert result.total_usage["receipts"] == 5
    assert result.total_usage["usage_complete"] is True
    assert len(result.total_usage["routes"]) == 5
    assert len(result.intents) == 1
    assert result.intents[0].decision_schema_version == 2
    assert result.intents[0].target_weight_bps == 2500
    assert result.run_record.intent_actions[0]["target_weight_bps"] == 2500
    assert store.get_binding(result.run_record.run_id)["binding_hash"] == result.team_binding_hash
    requests = store.list_requests(result.run_record.run_id)
    assert len(requests) == 5
    assert all(row["request"]["status"] == "PREFLIGHTED" and row["result"]["status"] == "SUCCEEDED"
               for row in requests)
    assert all(len(row["attempts"]) == 1 for row in requests)
    for role_record in (row for row in result.role_records if row.role_kind == MODEL):
        assert role_record.model_version == "source-model@1"
        assert role_record.usage["calls"] == 1
        assert role_record.usage["routes"][0]["logical_request_id"] in role_record.usage["request_ids"]
        assert role_record.usage["routes"][0]["start_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/2"
    runner.finalize_run(result.run_record, "research-result@2")
    assert store.list_runs()[-1]["record_schema"] == "AQN-TEAM-RUN-RECORD/2"
    assert all(row["record_schema"] == "AQN-TEAM-ROLE-RECORD/2" for row in store.list_roles())


@pytest.mark.parametrize(("role_id", "kind", "other_instrument"), [
    ("market_analyst", "financial", False),
    ("news_announcement_analyst", "raw", False),
    ("counter_reviewer", "raw", True),
    ("synthesizer", "raw", True),
    ("synthesizer", "financial", False),
])
def test_v2_role_cannot_cite_task_refs_outside_its_visible_scope(
    tmp_path: Path, monkeypatch, role_id: str, kind: str, other_instrument: bool,
    *, isolated_profile_lease_factory,
) -> None:
    evidence, task, second = _multi_instrument_inputs()
    hidden_ref = f"{kind}:{second if other_instrument else INSTRUMENT}"
    assert hidden_ref in task.evidence_refs

    def response(role, messages, request_task):
        content = _response(role, messages, request_task)
        binding = _messages_binding(messages)
        if role != role_id or binding.get("instrument_id", INSTRUMENT) != INSTRUMENT:
            return content
        payload = json.loads(content)
        if role == "counter_reviewer":
            row = payload["items"][0]
        elif role == "synthesizer":
            # The request includes both instruments. It still cannot cite
            # the other instrument's direct evidence in this intent.
            row = payload["intents"][0]
        else:
            row = payload
        row["evidence_refs"] = [hidden_ref]
        return json.dumps(payload)

    monkeypatch.setattr(SourceRoleRouter, "response", staticmethod(response))
    with pytest.raises(ResearchTeamError, match="evidence refs out of scope") as caught:
        _run_inputs(
            tmp_path, evidence, task, _binding(task, evidence),
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
    assert caught.value.code == TEAM_ROLE_OUTPUT_INVALID


def test_v2_compact_citations_resolve_and_prior_refs_remain_available_to_synthesis(
    tmp_path: Path, monkeypatch, *, isolated_profile_lease_factory,
) -> None:
    evidence, task, second = _multi_instrument_inputs()
    projection = ApplicationRuntime._team_v2_reference_projection
    _, aliases = projection(evidence, task.evidence_refs)
    alias_by_ref = {ref: alias for alias, ref in aliases.items()}

    def response(role, messages, request_task):
        payload = json.loads(_response(role, messages, request_task))
        binding = _messages_binding(messages)
        if role == "fundamental_analyst":
            ref = f"financial:{binding['instrument_id']}"
            alias = alias_by_ref[ref]
            assert alias in binding["evidence_refs"]
            payload["evidence_refs"] = [alias]
        elif role == "counter_reviewer":
            payload["counter_items"] = [row["claim"] for row in payload.pop("items")]
        elif role == "synthesizer":
            for intent, prior in zip(payload["intents"], binding["prior"]["fundamental_analyst"]):
                ref = f"financial:{intent['instrument_id']}"
                assert alias_by_ref[ref] not in binding["evidence_refs"]
                assert prior["instrument_id"] == intent["instrument_id"]
                assert prior["evidence_refs"] == [ref]
                intent["evidence_refs"] = [ref]
        return json.dumps(payload)

    monkeypatch.setattr(SourceRoleRouter, "response", staticmethod(response))
    _, result, _, _ = _run_inputs(
        tmp_path, evidence, task, _binding(task, evidence, compact=True),
        local_projection=projection, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )

    assert result.run_record.status == RUN_COMPLETED
    assert [intent.evidence_refs for intent in result.intents] == [
        (f"financial:{INSTRUMENT}",), (f"financial:{second}",),
    ]


def test_role_usage_keeps_fallback_attempts_and_omits_mixed_model_summary(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    evidence, task, second = _multi_instrument_inputs()
    binding = _binding_with_market_fallback(task, evidence)
    runner, result, store, router = _run_inputs(
        tmp_path, evidence, task, binding, fallback_instrument=second,
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    market = next(row for row in result.role_records if row.role_id == "market_analyst")
    assert market.model_version is None
    assert market.usage["model"] is None
    assert market.usage["calls"] == 3
    assert market.usage["receipts"] == 2
    assert [row["requested_model_id"] for row in market.usage["routes"]] == [
        "source-model@1", "source-model@1", "backup-model@1",
    ]
    assert [row["status"] for row in market.usage["routes"]] == [
        "SUCCEEDED", "FAILED", "SUCCEEDED",
    ]
    assert market.usage["routes"][1]["fallback_reason"] == "SOURCE_PRIMARY_FAILURE"
    assert result.total_usage["calls"] == 10
    assert result.total_usage["receipts"] == 9
    market_requests = [item for item in store.list_requests(result.run_record.run_id)
                       if item["request"]["role_id"] == "market_analyst"]
    assert len(market_requests) == 2
    assert len(market_requests[1]["attempts"]) == 2
    assert router.external_calls.count("market_analyst") == 3


def test_missing_required_news_blocks_before_any_role_request_or_binding_write(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    evidence = _evidence(with_news=False)
    task = _task(evidence)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = SourceRoleRouter(store)
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    with pytest.raises(ResearchTeamError) as caught:
        runner.run(
            task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
            now=NOW, completion_clock=lambda: DONE, local_projection=None,
            team_binding=_binding(task, evidence),
        )
    assert caught.value.code == TEAM_REQUIRED_EVIDENCE_UNAVAILABLE
    assert not router.external_calls
    assert not store.path.exists()


def test_binding_cannot_predate_its_task_start(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    evidence = _evidence()
    task = _task(evidence)
    payload = dict(_binding(task, evidence))
    payload.pop("binding_hash")
    payload["created_at"] = "2026-09-14T18:00:59+08:00"
    binding = build_team_binding(payload)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = SourceRoleRouter(store)
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    with pytest.raises(ResearchTeamError) as caught:
        runner.run(
            task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
            now=NOW, completion_clock=lambda: DONE, local_projection=None,
            team_binding=binding,
        )
    assert caught.value.code == "TEAM_BINDING_MISMATCH"
    assert not router.external_calls
    assert not store.path.exists()


def test_failed_dispatched_attempt_remains_in_failed_run_usage(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    evidence = _evidence()
    task = _task(evidence)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = SourceRoleRouter(store, fail_role="market_analyst")
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    with pytest.raises(ResearchTeamError) as caught:
        runner.run(
            task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
            now=NOW, completion_clock=lambda: DONE, local_projection=None,
            team_binding=_binding(task, evidence),
        )
    assert caught.value.code == TEAM_ROLE_REQUEST_FAILED
    assert router.external_calls == ["market_analyst"]
    failed = store.list_runs()[-1]
    assert failed["status"] == "FAILED"
    assert failed["total_usage"]["calls"] == 1
    assert failed["total_usage"]["receipts"] == 0
    assert failed["total_usage"]["reserved_cost"] == "0.02"
    # The failed provider attempt reports no input token count; a known
    # reservation does not turn unknown usage into complete usage.
    assert failed["total_usage"]["input_tokens"] is None
    assert failed["total_usage"]["usage_complete"] is False
    route = failed["total_usage"]["routes"][0]
    assert route["status"] == "FAILED"
    assert route["requested_model_id"] == "source-model@1"
    assert route["error_code"] == "SOURCE_PROVIDER_FAILED"


@pytest.mark.parametrize("tamper", ["logical_request_id", "receipt_request_id"])
def test_v2_completion_ids_must_match_logical_and_selected_attempt(tmp_path: Path, tamper: str, *, isolated_profile_lease_factory) -> None:
    evidence = _evidence()
    task = _task(evidence)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = SourceRoleRouter(store, tamper_completion=tamper)
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    with pytest.raises(ResearchTeamError) as caught:
        runner.run(
            task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
            now=NOW, completion_clock=lambda: DONE, local_projection=None,
            team_binding=_binding(task, evidence),
        )
    assert caught.value.code == TEAM_ROLE_REQUEST_INDETERMINATE
    failed = store.list_runs()[-1]
    assert failed["status"] == "FAILED"
    assert failed["total_usage"]["calls"] == 1
    assert failed["total_usage"]["receipts"] == 1
    request_journal = store.list_requests(failed["run_id"])[0]
    assert request_journal["result"]["status"] == "SUCCEEDED"
    assert request_journal["result"]["selected_attempt_id"] != request_journal["request"]["request_id"]


def test_primary_capacity_rejection_archives_full_input_and_never_dispatches(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    evidence = _evidence()
    task = _task(evidence)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = SourceRoleRouter(store, reject_primary=True)
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    with pytest.raises(ResearchTeamError) as caught:
        runner.run(
            task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
            now=NOW, completion_clock=lambda: DONE, local_projection=None,
            team_binding=_binding(task, evidence),
        )
    assert caught.value.code == TEAM_ROLE_CAPACITY_UNAVAILABLE
    assert not router.external_calls
    requests = store.list_requests(ResearchTeamRunner._run_id(task, ROLE_SPEC_VERSION))
    assert requests
    assert requests[0]["request"]["status"] == "PREFLIGHT_FAILED"
    assert requests[0]["request"]["preflight_error"] == "ROLE_PRIMARY_CAPACITY_UNAVAILABLE"
    assert requests[0]["request"]["messages"]
    assert requests[0]["attempts"] == ()


def test_preflight_exception_text_is_not_persisted_and_has_stable_failure_code(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    evidence = _evidence()
    task = _task(evidence)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = SourceRoleRouter(store, unavailable_preflight=True)
    runner = ResearchTeamRunner(role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router)
    with pytest.raises(ResearchTeamError) as caught:
        runner.run(
            task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
            now=NOW, completion_clock=lambda: DONE, local_projection=None,
            team_binding=_binding(task, evidence),
        )
    assert caught.value.code == TEAM_ROLE_CAPACITY_UNAVAILABLE
    assert not router.external_calls
    requests = store.list_requests(ResearchTeamRunner._run_id(task, ROLE_SPEC_VERSION))
    saved = requests[0]["request"]
    assert saved["preflight_error"] == "ROLE_CAPACITY_PREFLIGHT_FAILED"
    assert saved["preflight"] is None and saved["messages"]
    assert "secret" not in json.dumps(saved, ensure_ascii=False).lower()
