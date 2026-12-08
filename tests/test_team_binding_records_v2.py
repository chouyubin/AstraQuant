from __future__ import annotations

from dataclasses import asdict
import json
import hashlib
import sqlite3
from pathlib import Path

import pytest

from aq_next.contracts import digest
from aq_next.providers.team_model_config import route_binding_identity
from aq_next.research.team_binding import (
    BINDING_SCHEMA_ID,
    CAPACITY_PREFLIGHT_SCHEMA_ID,
    MODEL_ROLE_IDS,
    ROLE_DEPENDENCIES,
    ROLE_SPEC_VERSION,
    TeamBindingError,
    build_team_binding,
    expected_role_wire_body,
    team_binding_hash,
    validate_role_capacity_preflight,
    validate_team_binding,
)
from aq_next.research.team import RoleRecord
from aq_next.research.team_runtime import _wire_body_matches_request
from aq_next.research.team_records import TeamRecordStore


def _route() -> dict:
    return {
        "provider_id": "provider.test",
        "public_connection_digest": "1" * 64,
        "endpoint_identity": "https://gateway.example/v1",
        "protocol": "openai-chat-completions",
        "deployment": "paper-test",
        "credential_ref": None,
        "requested_model_id": "model.test.v2",
        "request_options": {"reasoning_effort": "medium"},
        "capacity": {
            "context_tokens": 8192,
            "output_tokens": 100,
            "max_input_bytes": 200_000,
            "max_response_bytes": 40_000,
            "capacity_basis": {
                "kind": "TRUSTED_CATALOG",
                "source_ref": "catalog@2026-10-04",
                "observed_at": "2026-10-04T09:00:00+08:00",
            },
            "token_count_method": {"method_id": "tokenizer.test@1", "source_ref": "tokenizer-package@1"},
        },
        "timeout_seconds": 30,
        "concurrency_limit": 1,
    }


def _binding(run_id: str = "TEAMRUN2-test") -> dict:
    rows = []
    for order, role_id in enumerate(MODEL_ROLE_IDS, start=1):
        rows.append({
            "role_id": role_id,
            "order": order,
            "depends_on": list(ROLE_DEPENDENCIES[role_id]),
            "prompt_digest": (hex(order)[2:] * 64)[:64],
            "response_schema_digest": (hex(order + 5)[2:] * 64)[:64],
            "primary": _route(),
            "fallbacks": [],
        })
    return build_team_binding({
        "schema_id": BINDING_SCHEMA_ID,
        "run_id": run_id,
        "task_id": "task-v2",
        "task_payload_digest": "a" * 64,
        "snapshot_id": "snapshot-v2",
        "snapshot_hash": "b" * 64,
        "evidence_digest": "c" * 64,
        "account_id": "paper-account@1",
        "profile_id": "engineering-profile@1",
        "account_profile_binding_id": "account-profile-binding@1",
        "strategy_version": "strategy@1",
        "preset_id": "preset@1",
        "preset_version": "draft@1",
        "preset_digest": "d" * 64,
        "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
        "created_at": "2026-10-04T10:00:00+08:00",
        "expires_at": "2026-10-04T11:00:00+08:00",
        "role_spec_version": ROLE_SPEC_VERSION,
        "roles": rows,
        "usage_grant": {"grant_id": "model-grant@1", "version": 1, "account_id": "paper-account@1"},
    })


@pytest.mark.parametrize(
    ("provider_id", "protocol"),
    (
        ("provider.test", "anthropic-messages"),
        ("USER_CONFIGURED_ANTHROPIC", "google-gemini-generate-content"),
        ("USER_CONFIGURED_GOOGLE_GEMINI", "openai-chat-completions"),
    ),
)
def test_native_team_route_requires_exact_provider_protocol_pair(provider_id, protocol):
    payload = _binding()
    payload.pop("binding_hash")
    route = payload["roles"][0]["primary"]
    route["provider_id"] = provider_id
    route["protocol"] = protocol

    with pytest.raises(TeamBindingError, match="PROVIDER_PROTOCOL_MISMATCH"):
        build_team_binding(payload)


def _request_and_preflight(binding: dict) -> tuple[dict, dict]:
    role = binding["roles"][0]
    request_id = f"team:task-v2:market_analyst:CN.SH.600000:{binding['binding_hash']}"
    messages = [{"role": "system", "content": "bound prompt"}, {"role": "user", "content": "full input"}]
    response_format = {"type": "json_schema", "json_schema": {"name": "bound", "strict": True, "schema": {}}}
    canonical_input = json.dumps(
        {"messages": messages, "response_format": response_format},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    preflight = {
        "schema_id": CAPACITY_PREFLIGHT_SCHEMA_ID,
        "binding_hash": binding["binding_hash"],
        "role_id": "market_analyst",
        "request_id": request_id,
        "input_digest": digest({"messages": messages, "response_format": response_format}),
        "routes": [{
            "route_index": index,
            "route_digest": digest(route),
            "status": "QUALIFIED",
            "reason": None,
            "input_bytes": len(canonical_input),
            "input_tokens": 40,
            "reserved_output_tokens": route["capacity"]["output_tokens"],
            "context_tokens": route["capacity"]["context_tokens"],
            "max_input_bytes": route["capacity"]["max_input_bytes"],
            "capacity_basis_kind": route["capacity"]["capacity_basis"]["kind"],
            "token_count_method": route["capacity"]["token_count_method"],
        } for index, route in enumerate([role["primary"], *role["fallbacks"]])],
    }
    request = {
        "record_schema": "AQN-TEAM-ROLE-REQUEST/2",
        "request_id": request_id,
        "run_id": binding["run_id"],
        "task_id": binding["task_id"],
        "binding_hash": binding["binding_hash"],
        "role_id": "market_analyst",
        "instrument_id": "CN.SH.600000",
        "messages": messages,
        "response_format": response_format,
        "input_digest": preflight["input_digest"],
        "preflight": preflight,
        "status": "PREFLIGHTED",
        "preflight_error": None,
        "created_at": "2026-10-04T10:00:05+08:00",
    }
    return request, preflight


def _start_v2(binding: dict, request: dict, *, route_index: int = 0) -> dict:
    role = next(row for row in binding["roles"] if row["role_id"] == request["role_id"])
    route = [role["primary"], *role["fallbacks"]][route_index]
    if route["protocol"] == "openai-responses":
        schema = request["response_format"]["json_schema"]
        wire_body = {
            "model": route["requested_model_id"], "input": request["messages"],
            "max_output_tokens": route["capacity"]["output_tokens"],
            "reasoning": {"effort": route["request_options"]["reasoning_effort"]},
            "text": {"format": {"type": "json_schema", **schema}},
        }
    else:
        wire_body = {
            "model": route["requested_model_id"], "messages": request["messages"],
            "max_tokens": route["capacity"]["output_tokens"],
            **route["request_options"], "response_format": request["response_format"],
        }
    wire_bytes = json.dumps(wire_body, ensure_ascii=False, sort_keys=True,
                            separators=(",", ":"), allow_nan=False).encode("utf-8")
    route_digest = digest(route)
    return {
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/2",
        "attempt_id": f"{request['request_id']}:route:{route_index}:{route_digest[:16]}",
        "request_id": request["request_id"], "run_id": request["run_id"], "task_id": request["task_id"],
        "binding_hash": request["binding_hash"], "role_id": request["role_id"],
        "route_index": route_index, "route_digest": route_digest,
        "provider_id": route["provider_id"], "requested_model_id": route["requested_model_id"],
        "wire_body": wire_body, "body_digest": hashlib.sha256(wire_bytes).hexdigest(),
        "budget_request_identity_hash": "e" * 64, "created_at": "2026-10-04T10:00:06+08:00",
    }


def _mimo_binding() -> dict:
    binding = _binding()
    payload = json.loads(json.dumps(binding, ensure_ascii=False))
    payload.pop("binding_hash")
    payload["roles"][0]["primary"]["endpoint_identity"] = "https://api.xiaomimimo.com/v1"
    return build_team_binding(payload)


def _start_v3(binding: dict, request: dict, *, route_index: int = 0) -> dict:
    role = next(row for row in binding["roles"] if row["role_id"] == request["role_id"])
    route = [role["primary"], *role["fallbacks"]][route_index]
    wire_body = expected_role_wire_body(route, request["messages"], request["response_format"])
    wire_bytes = json.dumps(wire_body, ensure_ascii=False, sort_keys=True,
                            separators=(",", ":"), allow_nan=False).encode("utf-8")
    route_digest = digest(route)
    return {
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/3",
        "attempt_id": f"{request['request_id']}:route:{route_index}:{route_digest[:16]}",
        "request_id": request["request_id"], "run_id": request["run_id"], "task_id": request["task_id"],
        "binding_hash": request["binding_hash"], "role_id": request["role_id"],
        "route_index": route_index, "route_digest": route_digest,
        "provider_id": route["provider_id"], "requested_model_id": route["requested_model_id"],
        "wire_body": wire_body, "body_digest": hashlib.sha256(wire_bytes).hexdigest(),
        "budget_request_identity_hash": "f" * 64, "created_at": "2026-10-04T10:00:06+08:00",
    }


def _attempt_result(start: dict, *, status: str, content: str | None = None) -> dict:
    succeeded = status == "SUCCEEDED"
    return {
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-RESULT/1",
        "attempt_id": start["attempt_id"], "request_id": start["request_id"],
        "run_id": start["run_id"], "task_id": start["task_id"],
        "binding_hash": start["binding_hash"], "role_id": start["role_id"],
        "route_index": start["route_index"], "route_digest": start["route_digest"],
        "status": status, "fallback_reason": None, "response_reported_model": None,
        "response_model_source": "UNKNOWN", "response_model_verified": False,
        "input_tokens": 30, "output_tokens": 10 if succeeded else 0, "reserved_cost": "0.01",
        "response_content": content if succeeded else None,
        "response_digest": digest(content) if succeeded and content is not None else None,
        "error_code": None if succeeded else "PROVIDER_TIMEOUT",
        "completed_at": "2026-10-04T10:00:07+08:00",
    }


def _role_record() -> RoleRecord:
    return RoleRecord(
        record_id="TR-legacy-role", run_id="legacy-run", task_id="legacy-task",
        role_id="market_analyst", role_kind="MODEL", snapshot_hash="a" * 64,
        depends_on=("evidence_service",), input_digest="b" * 64, model_version="model@1",
        config_version="research-team-roles@1|market_analyst", created_at="2026-10-04T10:00:00+08:00",
        completed_at="2026-10-04T10:00:01+08:00", status="COMPLETED", conclusion={"action": "HOLD"},
        evidence_refs=("raw:1",), counter_evidence=(), invalidation_conditions=(), limitations=(),
        upstream_refs=(), usage={"calls": 1}, error=None, persisted_at="2026-10-04T10:00:01+08:00",
    )


def test_binding_builder_computes_hash_but_validation_requires_it() -> None:
    binding = _binding()
    payload = dict(binding)
    expected_hash = payload.pop("binding_hash")
    assert validate_team_binding(binding)["binding_hash"] == expected_hash
    assert team_binding_hash(payload) == expected_hash
    with pytest.raises(TeamBindingError, match="TEAM_BINDING_INVALID:BINDING_HASH_REQUIRED"):
        validate_team_binding(payload)
    with pytest.raises(TeamBindingError, match="TEAM_BINDING_INVALID:TOP_LEVEL_TYPE"):
        team_binding_hash(None)  # type: ignore[arg-type]


def test_frozen_legacy_openai_hashes_and_start2_payload_roundtrip(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    legacy_identity = {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "36d84c150035422bf0d98e76db09b6cd8f7ea4ac820e5745877217d7ac9b8e95",
        "endpoint_identity": "https://models.example.test/v1",
        "protocol": "openai-responses",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "AQN_MODEL_API_KEY",
        "requested_model_id": "news-v1",
    }
    assert route_binding_identity({
        "provider_type": "openai-compatible",
        "base_url": "https://models.example.test/v1",
        "protocol": "openai-responses",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "AQN_MODEL_API_KEY",
        "model_id": "news-v1",
    }) == legacy_identity

    payload = {key: value for key, value in _binding().items() if key != "binding_hash"}
    for role in payload["roles"]:
        role["primary"].update(legacy_identity)
    binding = build_team_binding(payload)
    assert binding["binding_hash"] == "095c2e11958999c71bb27689b9873ab8cbe881e542dcd7c1367d716b3ee083a9"

    route = binding["roles"][0]["primary"]
    assert digest(route) == "60132fd917df414b5b403fb2872603a33037034c365338806c836c825b4512a7"
    request, _preflight = _request_and_preflight(binding)
    start = _start_v2(binding, request)
    assert start["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/2"
    assert start["attempt_id"] == (
        "team:task-v2:market_analyst:CN.SH.600000:"
        "095c2e11958999c71bb27689b9873ab8cbe881e542dcd7c1367d716b3ee083a9:"
        "route:0:60132fd917df414b"
    )
    assert start["body_digest"] == "02cdad3b21e588d51c53b5c1b922766f463e38af675ad3ad4e5491b5572f46fe"

    lease = isolated_profile_lease_factory(tmp_path)
    store = TeamRecordStore(tmp_path, profile_lease=lease)
    store.put_binding(binding)
    store.put_request(request)
    assert store.put_attempt_started_v2_once(start)
    cold_store = TeamRecordStore(tmp_path, profile_lease=lease)
    journal = cold_store.list_requests(binding["run_id"])
    assert journal[0]["attempts"][0]["start"] == start


def test_preflight_rows_match_the_core_contract_and_unknown_capacity_cannot_qualify() -> None:
    binding = _binding()
    request, preflight = _request_and_preflight(binding)
    route_row_fields = {
        "route_index", "route_digest", "status", "reason", "input_bytes", "input_tokens",
        "reserved_output_tokens", "context_tokens", "max_input_bytes", "capacity_basis_kind",
        "token_count_method",
    }
    assert set(preflight["routes"][0]) == route_row_fields
    validated = validate_role_capacity_preflight(
        preflight, binding=binding, role_id="market_analyst", request_id=request["request_id"],
        messages=request["messages"], response_format=request["response_format"],
    )
    assert validated["routes"][0]["status"] == "QUALIFIED"
    assert set(validated["routes"][0]) == route_row_fields

    extra = json.loads(json.dumps(preflight))
    extra["routes"][0]["max_response_bytes"] = 40_000
    with pytest.raises(TeamBindingError, match="CAPACITY_PREFLIGHT_ROUTE_FIELDS"):
        validate_role_capacity_preflight(
            extra, binding=binding, role_id="market_analyst", request_id=request["request_id"],
            messages=request["messages"], response_format=request["response_format"],
        )

    unknown_binding = json.loads(json.dumps(binding))
    unknown_binding.pop("binding_hash")
    unknown_binding["roles"][0]["primary"]["capacity"]["capacity_basis"]["kind"] = "CONSERVATIVE_UNKNOWN"
    unknown_binding = build_team_binding(unknown_binding)
    request, unknown_preflight = _request_and_preflight(unknown_binding)
    unknown_preflight["routes"][0]["route_digest"] = digest(unknown_binding["roles"][0]["primary"])
    unknown_preflight["routes"][0]["capacity_basis_kind"] = "CONSERVATIVE_UNKNOWN"
    unknown_preflight["routes"][0]["status"] = "REJECTED"
    unknown_preflight["routes"][0]["reason"] = "CAPACITY_BASIS_UNKNOWN"
    assert validate_role_capacity_preflight(
        unknown_preflight, binding=unknown_binding, role_id="market_analyst", request_id=request["request_id"],
        messages=request["messages"], response_format=request["response_format"],
    )["routes"][0]["status"] == "REJECTED"


def test_v1_store_reads_do_not_create_v2_tables_or_change_legacy_payload(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    record = _role_record()
    expected = asdict(record)
    expected.pop("team_binding_hash")
    expected_json = json.dumps(expected, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    store.put_role(record)
    with sqlite3.connect(store.path) as db:
        stored = db.execute("SELECT payload FROM team_role_records WHERE record_id=?", (record.record_id,)).fetchone()[0]
        assert stored == expected_json
        before_tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "team_binding_records" not in before_tables
        assert "team_request_records" not in before_tables

    assert store.get_binding("missing") is None
    assert store.list_bindings() == ()
    assert store.list_requests("missing") == ()
    assert store.event_facts("BINDING")["rows"] == []
    assert store.archive_binding_records()["bindings"] == ()
    with sqlite3.connect(store.path) as db:
        after_tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        stored_after = db.execute("SELECT payload FROM team_role_records WHERE record_id=?", (record.record_id,)).fetchone()[0]
    assert after_tables == before_tables
    assert stored_after == expected_json


def test_v2_attempt_start_is_idempotent_and_success_result_is_selected_once(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _binding()
    store.put_binding(binding)
    request, preflight = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v2(binding, request)
    attempt_id = start["attempt_id"]
    dispatch_count = 0
    if store.put_attempt_started_v2_once(start):
        dispatch_count += 1
    if store.put_attempt_started_v2_once(start):
        dispatch_count += 1
    assert dispatch_count == 1
    assert store.put_attempt_started_v2(start) == start

    content = '{"direction":"HOLD"}'
    attempt_result = _attempt_result(start, status="SUCCEEDED", content=content)
    store.put_attempt_result(attempt_result)
    terminal = {
        "record_schema": "AQN-TEAM-ROLE-RESULT/2",
        "request_id": request["request_id"],
        "run_id": binding["run_id"],
        "task_id": binding["task_id"],
        "binding_hash": binding["binding_hash"],
        "role_id": "market_analyst",
        "status": "SUCCEEDED",
        "selected_attempt_id": attempt_id,
        "response_content": content,
        "response_digest": digest(content),
        "error_code": None,
        "completed_at": "2026-10-04T10:00:08+08:00",
    }
    store.put_request_result(terminal)
    store.put_request_result(terminal)
    request_journal = store.list_requests(binding["run_id"])[0]
    assert request_journal["result"] == terminal
    assert len(request_journal["attempts"]) == 1
    assert request_journal["attempts"][0]["result"]["response_digest"] == digest(content)
    with sqlite3.connect(store.path) as db:
        saved_payload, saved_hash = db.execute(
            "SELECT payload,payload_hash FROM team_request_attempt_start_records WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
    assert saved_payload == store._json_payload(start)[0]
    assert saved_hash == store._json_payload(start)[1]
    with pytest.raises(ValueError, match="TEAM_REQUEST_ATTEMPT_RESULT_INVALID"):
        store.put_attempt_result({**attempt_result, "response_digest": "0" * 64})


def test_start3_mimo_effective_options_are_journaled_and_receipt_bound(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _mimo_binding()
    store.put_binding(binding)
    request, _ = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v3(binding, request)
    assert start["wire_body"]["thinking"] == {"type": "disabled"}
    wire_bytes = json.dumps(start["wire_body"], ensure_ascii=False, sort_keys=True,
                            separators=(",", ":"), allow_nan=False).encode("utf-8")
    assert hashlib.sha256(wire_bytes).hexdigest() == start["body_digest"]
    assert store.put_attempt_started_v3_once(start)
    assert not store.put_attempt_started_v3_once(start)

    content = '{"direction":"HOLD"}'
    store.put_attempt_result(_attempt_result(start, status="SUCCEEDED", content=content))
    terminal = {
        "record_schema": "AQN-TEAM-ROLE-RESULT/2", "request_id": request["request_id"],
        "run_id": binding["run_id"], "task_id": binding["task_id"],
        "binding_hash": binding["binding_hash"], "role_id": request["role_id"],
        "status": "SUCCEEDED", "selected_attempt_id": start["attempt_id"],
        "response_content": content, "response_digest": digest(content), "error_code": None,
        "completed_at": "2026-10-04T10:00:08+08:00",
    }
    store.put_request_result(terminal)
    journal = store.list_requests(binding["run_id"])[0]
    saved_start = journal["attempts"][0]["start"]
    assert saved_start == start
    assert journal["attempts"][0]["result"]["response_digest"] == terminal["response_digest"]
    assert journal["result"] == terminal


def test_journal_recovery_shares_start3_options_rule_and_keeps_start2_bytes_compatible() -> None:
    binding = _mimo_binding()
    request, _ = _request_and_preflight(binding)
    route = binding["roles"][0]["primary"]
    start3 = _start_v3(binding, request)
    assert _wire_body_matches_request(
        start3["wire_body"], request, route, "AQN-TEAM-ROLE-ATTEMPT-START/3",
    )
    tampered = {**start3["wire_body"], "unexpected": "value"}
    assert not _wire_body_matches_request(
        tampered, request, route, "AQN-TEAM-ROLE-ATTEMPT-START/3",
    )

    # START/2 keeps its historical route-only body interpretation and bytes.
    legacy_binding = _binding()
    legacy_request, _ = _request_and_preflight(legacy_binding)
    legacy_route = legacy_binding["roles"][0]["primary"]
    start2 = _start_v2(legacy_binding, legacy_request)
    assert _wire_body_matches_request(
        start2["wire_body"], legacy_request, legacy_route, "AQN-TEAM-ROLE-ATTEMPT-START/2",
    )


@pytest.mark.parametrize("tamper", ["extra_field", "mimo_option"])
def test_start3_rejects_extra_or_tampered_provider_options(
    tmp_path: Path, tamper: str, *, isolated_profile_lease_factory,
) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _mimo_binding()
    store.put_binding(binding)
    request, _ = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v3(binding, request)
    if tamper == "extra_field":
        start["wire_body"]["unsupported_option"] = True
    else:
        start["wire_body"]["thinking"] = {"type": "enabled"}
    start["body_digest"] = hashlib.sha256(
        json.dumps(start["wire_body"], ensure_ascii=False, sort_keys=True,
                   separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()
    with pytest.raises(ValueError, match="TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH"):
        store.put_attempt_started_v3_once(start)


def test_start2_rejects_related_request_payload_with_stale_hash(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _binding()
    store.put_binding(binding)
    request, _ = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v2(binding, request)
    with sqlite3.connect(store.path) as db:
        row = db.execute(
            "SELECT payload FROM team_request_records WHERE request_id=?", (request["request_id"],),
        ).fetchone()
        payload = json.loads(row[0])
        payload["created_at"] = "2026-10-04T10:00:04+08:00"
        changed = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        db.execute("DROP TRIGGER IF EXISTS trg_team_request_records_no_update")
        db.execute("UPDATE team_request_records SET payload=? WHERE request_id=?", (changed, request["request_id"]))
        db.commit()
    with pytest.raises(ValueError, match="TEAM_REQUEST_IMMUTABILITY_VIOLATION"):
        store.put_attempt_started_v2_once(start)


@pytest.mark.parametrize("tamper, expected", [
    ("nested_schema", "TEAM_REQUEST_ATTEMPT_SCHEMA_MISMATCH"),
    ("conflicting_output_alias", "TEAM_REQUEST_ATTEMPT_OUTPUT_CAPACITY_MISMATCH"),
    ("body_digest", "TEAM_REQUEST_ATTEMPT_BODY_DIGEST_MISMATCH"),
])
def test_responses_start2_requires_flat_schema_and_one_output_cap(
    tmp_path: Path, tamper: str, expected: str,
 *, isolated_profile_lease_factory) -> None:
    binding = _binding()
    payload = dict(binding)
    payload.pop("binding_hash")
    payload["roles"][0]["primary"]["protocol"] = "openai-responses"
    binding = build_team_binding(payload)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    store.put_binding(binding)
    request, _ = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v2(binding, request)
    body = dict(start["wire_body"])
    if tamper == "nested_schema":
        body["text"] = {"format": request["response_format"]}
    else:
        if tamper == "conflicting_output_alias":
            body["max_tokens"] = body["max_output_tokens"]
        else:
            body["input"] = [{"role": "user", "content": "different body"}]
    start["wire_body"] = body
    if tamper != "body_digest":
        start["body_digest"] = hashlib.sha256(
            json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        ).hexdigest()
    with pytest.raises(ValueError, match=expected):
        store.put_attempt_started_v2(start)


def test_start1_is_replayable_but_cannot_anchor_v2_selected_success(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _binding()
    store.put_binding(binding)
    request, preflight = _request_and_preflight(binding)
    store.put_request(request)
    route = binding["roles"][0]["primary"]
    route_digest = digest(route)
    attempt_id = f"{request['request_id']}:route:0:{route_digest[:16]}"
    start1 = {
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/1", "attempt_id": attempt_id,
        "request_id": request["request_id"], "run_id": request["run_id"],
        "task_id": request["task_id"], "binding_hash": request["binding_hash"],
        "role_id": request["role_id"], "route_index": 0,
        "route_digest": route_digest, "provider_id": route["provider_id"],
        "requested_model_id": route["requested_model_id"], "created_at": "2026-10-04T10:00:06+08:00",
    }
    assert store.put_attempt_started_once(start1)
    content = '{"direction":"HOLD"}'
    store.put_attempt_result(_attempt_result(start1, status="SUCCEEDED", content=content))
    terminal = {
        "record_schema": "AQN-TEAM-ROLE-RESULT/2", "request_id": request["request_id"],
        "run_id": request["run_id"], "task_id": request["task_id"],
        "binding_hash": request["binding_hash"], "role_id": request["role_id"],
        "status": "SUCCEEDED", "selected_attempt_id": attempt_id,
        "response_content": content, "response_digest": digest(content), "error_code": None,
        "completed_at": "2026-10-04T10:00:08+08:00",
    }
    with pytest.raises(ValueError, match="TEAM_REQUEST_SELECTED_ATTEMPT_WIRE_EVIDENCE_MISSING"):
        store.put_request_result(terminal)
    assert store.list_requests(binding["run_id"])[0]["result"] is None


def test_late_response_is_archived_once_and_never_changes_selected_fallback(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    binding = _binding()
    payload = dict(binding)
    payload.pop("binding_hash")
    payload["roles"][0]["fallbacks"] = [_route()]
    payload["roles"][0]["fallbacks"][0]["requested_model_id"] = "fallback-model@1"
    payload["roles"][0]["fallbacks"][0]["public_connection_digest"] = "2" * 64
    binding = build_team_binding(payload)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    store.put_binding(binding)
    request, _ = _request_and_preflight(binding)
    store.put_request(request)

    first_start = _start_v2(binding, request)
    store.put_attempt_started_v2(first_start)
    store.put_attempt_result(_attempt_result(first_start, status="INDETERMINATE"))
    late_content = '{"direction":"HOLD","late":true}'
    late = {
        "record_schema": "AQN-TEAM-ROLE-LATE-RESPONSE/1", "request_id": request["request_id"],
        "run_id": request["run_id"], "task_id": request["task_id"],
        "binding_hash": request["binding_hash"], "role_id": request["role_id"],
        "attempt_id": first_start["attempt_id"], "route_index": 0,
        "route_digest": first_start["route_digest"], "provider_id": first_start["provider_id"],
        "requested_model_id": first_start["requested_model_id"],
        "response_content": late_content, "response_digest": digest(late_content),
        "response_reported_model": None, "response_model_source": "UNKNOWN",
        "response_model_verified": False, "input_tokens": 30, "output_tokens": 8,
        "response_bytes": len(late_content.encode("utf-8")) + 2,
        "reason": "ATTEMPT_TERMINAL_SEALED", "observed_at": "2026-10-04T10:00:08+08:00",
    }
    late["late_id"] = digest({key: item for key, item in late.items()
                              if key not in {"late_id", "reason", "observed_at"}})
    too_small = {**late, "response_bytes": 1}
    too_small["late_id"] = digest({key: item for key, item in too_small.items()
                                   if key not in {"late_id", "reason", "observed_at"}})
    with pytest.raises(ValueError, match="TEAM_LATE_RESPONSE_INVALID"):
        store.put_late_response(too_small)
    first_archive = store.put_late_response(late)

    fallback_start = _start_v2(binding, request, route_index=1)
    store.put_attempt_started_v2(fallback_start)
    selected_content = '{"direction":"HOLD","fallback":true}'
    store.put_attempt_result(_attempt_result(fallback_start, status="SUCCEEDED", content=selected_content))
    terminal = {
        "record_schema": "AQN-TEAM-ROLE-RESULT/2", "request_id": request["request_id"],
        "run_id": request["run_id"], "task_id": request["task_id"],
        "binding_hash": request["binding_hash"], "role_id": request["role_id"],
        "status": "SUCCEEDED", "selected_attempt_id": fallback_start["attempt_id"],
        "response_content": selected_content, "response_digest": digest(selected_content),
        "error_code": None, "completed_at": "2026-10-04T10:00:09+08:00",
    }
    store.put_request_result(terminal)
    replay = {**late, "reason": "TERMINAL_SELECTION_CLOSED", "observed_at": "2026-10-04T10:00:10+08:00"}
    assert store.put_late_response(replay) == first_archive
    assert store.list_late_responses(binding["run_id"]) == (first_archive,)
    assert store.archive_binding_records()["late_responses"] == (first_archive,)
    journal = store.list_requests(binding["run_id"])[0]
    assert journal["result"] == terminal
    assert [item["start"]["attempt_id"] for item in journal["attempts"]] == [
        first_start["attempt_id"], fallback_start["attempt_id"],
    ]
    assert journal["attempts"][0]["result"]["status"] == "INDETERMINATE"
