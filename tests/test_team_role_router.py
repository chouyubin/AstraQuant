from __future__ import annotations

from datetime import datetime
from dataclasses import asdict, replace
from decimal import Decimal
from hashlib import sha256
from http.client import HTTPMessage
from io import BytesIO
import json
from pathlib import Path
import threading
import time
import uuid
from urllib.error import HTTPError

import pytest

from aq_next.contracts import digest
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    BudgetedProviderError,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
    ReservationStatus,
)
from aq_next.providers.configured_model import (
    ConfiguredModelCapability,
    ConfiguredModelError,
    load_configured_model,
    public_connection_digest,
)
from aq_next.providers.openai_compatible import LLMProviderConfig, OpenAICompatibleProvider
from aq_next.providers.settings import LLMSettingsStore
from aq_next.providers.team_model_config import (
    default_team_model_config,
    resolve_team_model_routes,
    route_binding_identity,
)
from aq_next.research.team import (
    ROLE_SPEC_VERSION, RUN_COMPLETED, RUN_FAILED,
    TEAM_ROLE_CAPACITY_UNAVAILABLE, TEAM_ROLE_OUTPUT_INVALID,
    ResearchTeamError, ResearchTeamRunner,
)
from aq_next.research.team_binding import (
    BINDING_SCHEMA_ID,
    MODEL_ROLE_IDS,
    ROLE_DEPENDENCIES,
    ROLE_SPEC_VERSION,
    build_team_binding,
)
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import (
    CapacityQualification,
    ROLE_OUTPUT_INVALID,
    ROLE_OUTPUT_VALIDATION_UNAVAILABLE,
    TeamRoleRouterError,
    TrustedCapacityRegistry,
    TrustedTeamRoleRouter,
)
from aq_next.research import team_router as imported_team_router
from test_research_team_v2_five_roles import (
    DONE as _TEAM_DONE,
    NOW as _TEAM_NOW,
    _binding as _team_binding,
    _evidence as _team_evidence,
    _response as _team_response,
    _task as _team_task,
)


_ACCOUNT = "paper-account@1"
_GRANT_ID = "model-usage@1"
_GRANT_VERSION = 1
_POINT = datetime.fromisoformat("2026-10-04T10:30:00+08:00")
_MESSAGES = [
    {"role": "system", "content": "只给结构化研究结果"},
    {"role": "user", "content": "受控输入🙂"},
]
_RESPONSE_FORMAT = {
    "type": "json_schema",
    "json_schema": {"name": "decision", "strict": True, "schema": {"type": "object"}},
}


class _Response:
    def __init__(self, payload: dict, url: str):
        self.raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.url = url

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, limit=-1):
        return self.raw if limit < 0 else self.raw[:limit]

    def geturl(self):
        return self.url


class _Opener:
    def __init__(
        self, *, content="{\"ok\":true}", before_response=None, sleep_seconds=0.0,
        input_tokens=12, output_tokens=5,
    ):
        self.content = content
        self.before_response = before_response
        self.sleep_seconds = sleep_seconds
        self.input_tokens = input_tokens
        self.output_tokens = output_tokens
        self.calls = []
        self._lock = threading.Lock()
        self.active = 0
        self.max_active = 0

    def __call__(self, request, *, timeout):
        with self._lock:
            self.calls.append((request, timeout))
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            if self.before_response is not None:
                self.before_response(request)
            if self.sleep_seconds:
                time.sleep(self.sleep_seconds)
            body = json.loads(request.data)
            if request.full_url.endswith("/messages"):
                model = body["model"]
                payload = {
                    "model": f"backend:{model}",
                    "content": [{"type": "text", "text": self.content}],
                    "usage": {"input_tokens": self.input_tokens, "output_tokens": self.output_tokens},
                }
            elif ":generateContent" in request.full_url:
                model = request.full_url.split("/models/", 1)[1].split(":", 1)[0]
                payload = {
                    "modelVersion": f"backend:{model}",
                    "candidates": [{"content": {"role": "model", "parts": [{"text": self.content}]}}],
                    "usageMetadata": {
                        "promptTokenCount": self.input_tokens,
                        "totalTokenCount": self.input_tokens + self.output_tokens,
                    },
                }
            else:
                payload = {
                    "model": f"backend:{body['model']}",
                    "choices": [{"message": {"content": self.content}}],
                    "usage": {"prompt_tokens": self.input_tokens, "completion_tokens": self.output_tokens},
                }
            return _Response(payload, request.full_url)
        finally:
            with self._lock:
                self.active -= 1


class _FailingOpener(_Opener):
    def __call__(self, request, *, timeout):
        with self._lock:
            self.calls.append((request, timeout))
        raise HTTPError(request.full_url, 500, "controlled failure", HTTPMessage(), BytesIO(b"ignored"))


class _TimeoutOpener(_Opener):
    def __call__(self, request, *, timeout):
        with self._lock:
            self.calls.append((request, timeout))
        raise TimeoutError("controlled response loss")


class _StatusOpener(_Opener):
    def __init__(self, status_code):
        super().__init__()
        self.status_code = status_code

    def __call__(self, request, *, timeout):
        with self._lock:
            self.calls.append((request, timeout))
        raise HTTPError(
            request.full_url, self.status_code, "controlled provider refusal",
            HTTPMessage(), BytesIO(b"controlled"),
        )


class _TeamRoleOpener:
    """Produce frozen runner role payloads through a test-only transport."""

    response = staticmethod(_team_response)

    def __init__(self, task):
        self.task = task
        self.calls = []

    def __call__(self, request, *, timeout):
        self.calls.append((request, timeout))
        body = json.loads(request.data)
        role_binding = json.loads(body["messages"][1]["content"].split("\n", 1)[0])
        content = self.response(role_binding["role_id"], body["messages"], self.task)
        payload = {
            "model": f"backend:{body['model']}",
            "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 128, "completion_tokens": 16},
        }
        return _Response(payload, request.full_url)


def _route(model="model.quick", *, endpoint="http://127.0.0.1:9911/v1", provider="fake-provider", timeout=10):
    connection = public_connection_digest(
        provider_id=provider,
        endpoint=endpoint,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_LOCAL",
        credential_ref="controlled-credential-ref",
    )
    return {
        "provider_id": provider,
        "public_connection_digest": connection,
        "endpoint_identity": endpoint,
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_LOCAL",
        "credential_ref": "controlled-credential-ref",
        "requested_model_id": model,
        "request_options": {},
        "capacity": {
            "context_tokens": 8192,
            "output_tokens": 64,
            "max_input_bytes": 100_000,
            "max_response_bytes": 20_000,
            "capacity_basis": {
                "kind": "TRUSTED_CATALOG",
                "source_ref": "fake-catalog@controlled-test",
                "observed_at": "2026-10-04T09:00:00+08:00",
            },
            "token_count_method": {
                "method_id": "fake-token-counter@1",
                "source_ref": "tests/test_team_role_router.py",
            },
        },
        "timeout_seconds": timeout,
        "concurrency_limit": 1,
    }


def _binding(*, fallback=False, timeout=10, role_timeouts=None):
    primary = _route(timeout=timeout)
    second = _route(
        "model.fallback", endpoint="http://127.0.0.1:9912/v1", provider="fake-provider-fallback", timeout=timeout,
    )
    role_timeouts = role_timeouts or {}
    roles = []
    for index, role_id in enumerate(MODEL_ROLE_IDS, start=1):
        role_primary = dict(primary)
        if role_id in role_timeouts:
            role_primary["timeout_seconds"] = role_timeouts[role_id]
        roles.append({
            "role_id": role_id,
            "order": index,
            "depends_on": list(ROLE_DEPENDENCIES[role_id]),
            "prompt_digest": f"{index:064x}",
            "response_schema_digest": f"{index + 10:064x}",
            "primary": role_primary,
            "fallbacks": [second] if fallback and role_id == "market_analyst" else [],
        })
    return build_team_binding({
        "schema_id": BINDING_SCHEMA_ID,
        "run_id": "RUN-role-router-controlled",
        "task_id": "TASK-role-router-controlled",
        "task_payload_digest": "a" * 64,
        "snapshot_id": "SNAPSHOT-controlled",
        "snapshot_hash": "b" * 64,
        "evidence_digest": "c" * 64,
        "account_id": _ACCOUNT,
        "profile_id": "CONTROLLED-test-profile",
        "account_profile_binding_id": "CONTROLLED-account-binding",
        "strategy_version": "strategy@controlled",
        "preset_id": "preset@controlled",
        "preset_version": "v1",
        "preset_digest": "d" * 64,
        "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
        "created_at": "2026-10-04T10:00:00+08:00",
        "expires_at": "2026-10-04T11:00:00+08:00",
        "role_spec_version": ROLE_SPEC_VERSION,
        "roles": roles,
        "usage_grant": {"grant_id": _GRANT_ID, "version": _GRANT_VERSION, "account_id": _ACCOUNT},
    })


def _counter(wire_bytes: bytes) -> int:
    # A deterministic controlled upper bound used only by these fake-router tests.
    return len(wire_bytes) // 4 + int(len(wire_bytes) % 4 != 0)


def _make_router(
    tmp_path, *, fallback=False, opener_overrides=None, qualify=True, unqualified_route_digests=(),
    timeout=10, role_timeouts=None, counter_function=_counter, clock_function=None, persist_binding=True,
    binding_override=None, on_configured_routes_exhausted=None, personal_research_dispatch_guard=None,
 isolated_profile_lease_factory):
    binding = binding_override or _binding(fallback=fallback, timeout=timeout, role_timeouts=role_timeouts)
    records = TeamRecordStore(tmp_path / "team-profile", profile_lease=isolated_profile_lease_factory(tmp_path / "team-profile"))
    if persist_binding:
        records.put_binding(binding)
    budget = BudgetStore(tmp_path / "budget" / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget" / "model-budget.sqlite3", parent=True))
    bounded_fixture = any(
        route["capacity"].get("admission_mode") == "BOUNDED"
        for role in binding["roles"]
        for route in (role["primary"], *role["fallbacks"])
    )
    budget.register_grant(BudgetGrant(
        _GRANT_ID, _GRANT_VERSION, _ACCOUNT, BudgetKind.MODEL, "TEST_UNITS",
        Decimal("100"), Decimal("1"), 100, 512,
        64_000 if bounded_fixture else 100_000,
    ))
    route_rows = {}
    for role in binding["roles"]:
        for route in [role["primary"], *role["fallbacks"]]:
            route_rows[digest(route)] = route
    openers = {}
    override = opener_overrides or {}
    clients = {}
    qualifications = []
    for route_digest, route in route_rows.items():
        opener = override.get(route_digest, _Opener())
        openers[route_digest] = opener
        provider_type = {
            "anthropic-messages": "anthropic",
            "google-gemini-generate-content": "google-gemini",
        }.get(route["protocol"], "openai-compatible")
        config = LLMProviderConfig(
            provider_type=provider_type,
            base_url=route["endpoint_identity"],
            quick_model=route["requested_model_id"],
            deep_model=route["requested_model_id"],
            protocol=route["protocol"],
            deployment=route["deployment"],
            api_key_ref=route["credential_ref"],
            timeout=route["timeout_seconds"],
            max_retries=0,
            max_output_tokens=route["capacity"]["output_tokens"],
            max_input_bytes=route["capacity"]["max_input_bytes"],
            compatibility_profile="CONTROLLED_TEST",
        )
        clients[route_digest] = BudgetedModelClient(
            store=budget,
            grant_id=_GRANT_ID,
            provider_config=config,
            api_key=None,
            evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"]),
            request_worst_cost=Decimal("1"),
            max_output_tokens=route["capacity"]["output_tokens"],
            timeout_seconds=route["timeout_seconds"],
            max_response_bytes=route["capacity"]["max_response_bytes"],
            opener=opener,
            enforce_budget=True,
        )
        if qualify and route_digest not in set(unqualified_route_digests):
            qualifications.append(CapacityQualification.for_bound_route(route, counter_function))
    router = TrustedTeamRoleRouter(
        binding=binding,
        record_store=records,
        route_clients=clients,
        capacity_registry=TrustedCapacityRegistry(qualifications),
        clock=clock_function or (lambda: ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK")),
        clock_ready=lambda: True,
        on_configured_routes_exhausted=on_configured_routes_exhausted,
        personal_research_dispatch_guard=personal_research_dispatch_guard,
    )
    return binding, records, budget, router, clients, openers


def _create_request(
    binding, records, router, *, role_id="market_analyst", request_id="logical-request-1",
    messages=None,
):
    request_messages = _MESSAGES if messages is None else messages
    request_id = f"{request_id}:{role_id}:{binding['binding_hash']}"
    preflight = router.preflight(role_id, request_id, request_messages, _RESPONSE_FORMAT)
    primary_qualified = preflight["routes"][0]["status"] in {"QUALIFIED", "BOUNDED"}
    request = {
        "record_schema": "AQN-TEAM-ROLE-REQUEST/2",
        "request_id": request_id,
        "run_id": binding["run_id"],
        "task_id": binding["task_id"],
        "binding_hash": binding["binding_hash"],
        "role_id": role_id,
        "instrument_id": "CN.SH.600000",
        "messages": request_messages,
        "response_format": _RESPONSE_FORMAT,
        "input_digest": preflight["input_digest"],
        "preflight": preflight,
        "status": "PREFLIGHTED" if primary_qualified else "PREFLIGHT_FAILED",
        "preflight_error": None if primary_qualified else "ROLE_PRIMARY_CAPACITY_UNAVAILABLE",
        "created_at": "2026-10-04T10:30:00+08:00",
    }
    records.put_request(request)
    return request, preflight


def _d041_binding(*, fallback=False, remote_primary=False):
    from copy import deepcopy
    binding = deepcopy(_binding(fallback=fallback))
    binding.pop("binding_hash")
    for role in binding["roles"]:
        for index, route in enumerate([role["primary"], *role["fallbacks"]]):
            route["requested_model_id"] = "qwen3.6-35b-a3b"
            if index > 0 or remote_primary:
                route["endpoint_identity"] = "https://remote.example/v1"
                route["deployment"] = "USER_CONFIGURED_REMOTE"
            route["public_connection_digest"] = public_connection_digest(
                provider_id=route["provider_id"], endpoint=route["endpoint_identity"],
                protocol=route["protocol"], deployment=route["deployment"], credential_ref=route["credential_ref"],
            )
    return build_team_binding(binding)


def _d041_guard(context):
    from aq_next.data.personal_research_policy import PersonalResearchPolicyError, validate_personal_research_model_route
    try:
        validate_personal_research_model_route(context, execution_mode="PAPER")
    except PersonalResearchPolicyError as error:
        return error.code
    return None


def test_d041_primary_and_fallback_preflight_admit_remote_routes_before_count(tmp_path, isolated_profile_lease_factory):
    seen = []
    binding, records, _, router, _, openers = _make_router(
        tmp_path, binding_override=_d041_binding(fallback=True),
        personal_research_dispatch_guard=_d041_guard,
        counter_function=lambda wire: seen.append(json.loads(wire)) or 20,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    _, preflight = _create_request(binding, records, router)
    assert [row["status"] for row in preflight["routes"]] == ["QUALIFIED", "QUALIFIED"]
    assert len(seen) == 2
    assert all(not opener.calls for opener in openers.values())


@pytest.mark.parametrize("failure", ["exception", "invalid", "revoke_after_reserve", "revoke_after_mark", "client_retarget"])
def test_d041_actual_send_rechecks_policy_and_client_identity(tmp_path, monkeypatch, isolated_profile_lease_factory, failure):
    state, contexts = {"fail": False}, []
    def guard(context):
        contexts.append(context)
        if state["fail"]:
            if failure == "exception":
                raise RuntimeError("synthetic-private-detail")
            if failure == "invalid":
                return {"allowed": True}
            return "PERSONAL_RESEARCH_POLICY_REVOKED"
        return _d041_guard(context)
    binding, records, budget, router, clients, openers = _make_router(
        tmp_path, binding_override=_d041_binding(), personal_research_dispatch_guard=guard,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    client = clients[digest(binding["roles"][0]["primary"])]
    expected = "PERSONAL_RESEARCH_POLICY_REVOKED"
    if failure in {"exception", "invalid"}:
        state["fail"] = True
        expected = "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
    elif failure == "client_retarget":
        client._base_url_identity = "https://remote.example/v1"
        expected = "ROLE_CLIENT_BINDING_MISMATCH"
    else:
        operation = "reserve" if failure == "revoke_after_reserve" else "mark_dispatched"
        original = getattr(budget, operation)
        def revoke(*args, **kwargs):
            result = original(*args, **kwargs)
            state["fail"] = True
            return result
        monkeypatch.setattr(budget, operation, revoke)
    with pytest.raises(TeamRoleRouterError, match=expected):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    journal = records.list_requests(binding["run_id"])[0]
    assert journal["attempts"][0]["result"]["error_code"] == expected
    assert all(not opener.calls for opener in openers.values())
    assert all(set(context) == {"account_id", "configuration_digest", "binding_hash", "role_id", "request_id",
        "route_digest", "phase", "provider_id", "endpoint_identity", "protocol", "deployment",
        "requested_model_id", "public_connection_digest"} for context in contexts)
    with pytest.raises(TypeError):
        contexts[0]["deployment"] = "USER_CONFIGURED_REMOTE"


def test_d041_local_qwen_and_strict_original_remote_behavior_remain_controlled(tmp_path, isolated_profile_lease_factory):
    for label, personal in [("personal", True), ("strict", False)]:
        binding, records, _, router, _, openers = _make_router(
            tmp_path / label, binding_override=_d041_binding(remote_primary=not personal),
            personal_research_dispatch_guard=_d041_guard if personal else lambda _: None,
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
        request, preflight = _create_request(binding, records, router)
        assert preflight["routes"][0]["status"] == "QUALIFIED"
        assert router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT).receipt.content == '{"ok":true}'
        assert sum(len(opener.calls) for opener in openers.values()) == 1


def _bounded_binding(*, basis_kind="CONSERVATIVE_UNKNOWN", context_tokens=None, fallback=False):
    binding = _binding(fallback=fallback)
    payload = {key: value for key, value in binding.items() if key != "binding_hash"}
    for role in payload["roles"]:
        for route in (role["primary"], *role["fallbacks"]):
            route["capacity"] = {
                "context_tokens": context_tokens,
                "output_tokens": min(64, context_tokens) if context_tokens is not None else 64,
                "max_input_bytes": 64_000,
                "max_response_bytes": 20_000,
                "capacity_basis": {
                    "kind": basis_kind,
                    "source_ref": (
                        "model-capacity-not-verified" if basis_kind == "CONSERVATIVE_UNKNOWN"
                        else f"{basis_kind.lower()}@controlled-test"
                    ),
                    "observed_at": "2026-10-04T09:00:00+08:00",
                },
                "token_count_method": {
                    "method_id": "TOKEN_COUNT_NOT_ESTIMATED",
                    "source_ref": "no-local-tokenizer-using-request-byte-and-output-bounds",
                },
                "admission_mode": "BOUNDED",
            }
    return build_team_binding(payload)


def _install_bounded_owner(binding, clients, router):
    from aq_next.research import team_capacity

    configuration = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
        "digest": "e" * 64,
        "account_id": binding["account_id"],
        "model_account_id": binding["account_id"],
        "model_grant_id": binding["usage_grant"]["grant_id"],
        "model_grant_version": binding["usage_grant"]["version"],
        "team_role_routes": [
            {"role_id": role["role_id"], "primary": role["primary"], "fallbacks": role["fallbacks"]}
            for role in binding["roles"]
        ],
    }
    owner = team_capacity._create_team_capacity_owner(
        configuration, clients, _token=team_capacity._OWNER_TOKEN,
    )
    router._capacity_registry = TrustedCapacityRegistry(_owner=owner)
    return owner, configuration


@pytest.mark.parametrize(
    ("protocol", "provider_id", "endpoint"),
    (
        ("anthropic-messages", "USER_CONFIGURED_ANTHROPIC", "http://127.0.0.1:9911/v1"),
        ("google-gemini-generate-content", "USER_CONFIGURED_GOOGLE_GEMINI", "http://127.0.0.1:9911"),
    ),
)
def test_native_protocols_prepare_all_five_role_bodies_through_the_original_router(
    tmp_path, isolated_profile_lease_factory, protocol, provider_id, endpoint,
):
    original = _binding()
    payload = {key: value for key, value in original.items() if key != "binding_hash"}
    for role in payload["roles"]:
        for route in [role["primary"], *role["fallbacks"]]:
            route["protocol"] = protocol
            route["provider_id"] = provider_id
            route["endpoint_identity"] = endpoint
            route["public_connection_digest"] = public_connection_digest(
                provider_id=provider_id, endpoint=endpoint, protocol=protocol,
                deployment=route["deployment"], credential_ref=route["credential_ref"],
            )
    binding = build_team_binding(payload)
    binding, _records, budget, router, clients, openers = _make_router(
        tmp_path, binding_override=binding,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )

    for role in binding["roles"]:
        route = role["primary"]
        client = clients[digest(route)]
        prepared = client.prepare_request(_MESSAGES, response_format=_RESPONSE_FORMAT)
        assert router._prepared_matches_route(
            route, client, prepared, _MESSAGES, _RESPONSE_FORMAT,
        )

    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def _controlled_native_credential_crypt(raw: bytes, *, decrypt: bool) -> bytes:
    marker = b"AQN-CONTROLLED-NATIVE-CREDENTIAL\0"
    if decrypt:
        if not raw.startswith(marker):
            raise ValueError("controlled test envelope mismatch")
        return raw[len(marker):]
    return marker + raw


class _NativeDirectoryOpener:
    def __init__(self, protocol, model_ids):
        self.protocol = protocol
        self.model_ids = tuple(model_ids)
        self.calls = []

    def __call__(self, request, *, timeout):
        self.calls.append((request, timeout))
        if self.protocol == "anthropic-messages":
            payload = {"data": [{
                "id": model_id,
                "max_input_tokens": 32_000,
                "max_tokens": 4_096,
                "capabilities": {"thinking": {"supported": True}},
            } for model_id in self.model_ids]}
        else:
            payload = {"models": [{
                "name": f"models/{model_id}",
                "inputTokenLimit": 32_000,
                "outputTokenLimit": 4_096,
                "supportedGenerationMethods": ["generateContent"],
                "thinking": True,
            } for model_id in self.model_ids]}
        return _Response(payload, request.full_url)


class _RoleAwareNativeOpener(_Opener):
    def __init__(self):
        super().__init__()

    def __call__(self, request, *, timeout):
        body = json.loads(request.data)
        if "messages" in body:
            text = " ".join(
                item.get("content", "") for item in body["messages"]
                if isinstance(item, dict) and isinstance(item.get("content"), str)
            )
            text += " " + str(body.get("system", ""))
        else:
            text = json.dumps(body, ensure_ascii=False)
        role_id = next((role for role in MODEL_ROLE_IDS if f"ROLE_ID::{role}" in text), None)
        if role_id is None:
            raise AssertionError("controlled role input was absent from the native body")
        self.content = json.dumps({"role": role_id}, separators=(",", ":"))
        return super().__call__(request, timeout=timeout)


@pytest.mark.parametrize(
    ("provider_type", "protocol", "provider_id", "endpoint"),
    (
        ("anthropic", "anthropic-messages", "USER_CONFIGURED_ANTHROPIC", "http://127.0.0.1:9961/v1"),
        ("google-gemini", "google-gemini-generate-content", "USER_CONFIGURED_GOOGLE_GEMINI", "http://127.0.0.1:9962"),
    ),
)
def test_saved_native_configuration_cold_reads_through_directory_to_durable_five_role_output(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
    provider_type, protocol, provider_id, endpoint,
):
    """Exercise the original saved-settings, route, usage and TeamRecordStore path with fake I/O."""
    import aq_next.providers.secret_store as secret_store
    import aq_next.providers.budgeted as budgeted

    monkeypatch.setattr(secret_store, "_crypt", _controlled_native_credential_crypt)
    openers = {}

    def controlled_transport(request, *, timeout, cancel_signal=None):
        if protocol == "anthropic-messages":
            model_id = json.loads(request.data)["model"]
        else:
            model_id = request.full_url.split("/models/", 1)[1].split(":", 1)[0]
        return openers[model_id](request, timeout=timeout)

    monkeypatch.setattr(budgeted, "_default_opener", controlled_transport)
    profile = tmp_path / ("native-profile-" + uuid.uuid4().hex)
    lease = isolated_profile_lease_factory(profile)
    records_root = tmp_path / ("native-team-records-" + uuid.uuid4().hex)
    records_lease = isolated_profile_lease_factory(records_root)
    budget_root = tmp_path / ("native-budget-" + uuid.uuid4().hex)
    budget_lease = isolated_profile_lease_factory(budget_root)
    model_ids = (
        f"{provider_type}-default",
        f"{provider_type}-market-override",
        f"{provider_type}-market-fallback",
    )
    credential_ref = f"{provider_type}-controlled-key-ref"
    config = LLMProviderConfig(
        provider_type=provider_type,
        base_url=endpoint,
        quick_model=model_ids[0],
        deep_model=model_ids[0],
        protocol=protocol,
        deployment="USER_CONFIGURED_LOCAL",
        api_key_ref=credential_ref,
        timeout=10,
        max_retries=0,
        max_output_tokens=64,
        max_input_bytes=100_000,
        enabled=True,
    )
    team_config = default_team_model_config()
    team_config["roles"][0]["override"] = {
        "provider_type": provider_type,
        "base_url": endpoint,
        "protocol": protocol,
        "deployment": "USER_CONFIGURED_LOCAL",
        "credential_ref": credential_ref,
        "model_id": model_ids[1],
    }
    team_config["roles"][0]["fallbacks"] = [{
        "provider_type": provider_type,
        "base_url": endpoint,
        "protocol": protocol,
        "deployment": "USER_CONFIGURED_LOCAL",
        "credential_ref": credential_ref,
        "model_id": model_ids[2],
    }]
    saved = LLMSettingsStore(profile, profile_lease=lease).save({
        **asdict(config),
        "team_model_config": team_config,
        "api_key": "fake-native-key",
    })
    assert saved["provider_type"] == provider_type

    # A newly constructed settings owner cold-reads the saved encrypted fake
    # credential and issues the original model capability for role clients.
    cold_store = LLMSettingsStore(profile, profile_lease=lease)
    cold_config, cold_key = cold_store.connection_settings()
    cold_team_config, cold_team_config_saved = cold_store.team_model_settings()
    assert cold_config == config
    assert cold_key == "fake-native-key"
    assert cold_team_config_saved is True
    assert cold_team_config == team_config
    capability = load_configured_model(
        profile, expected_model=model_ids[0], profile_lease=lease,
    )
    assert capability.provider_id == provider_id

    directory_opener = _NativeDirectoryOpener(protocol, model_ids)
    details = OpenAICompatibleProvider(
        capability.config, capability.api_key, opener=directory_opener,
    ).list_model_details()
    assert {item["id"] for item in details} == set(model_ids)
    if protocol == "anthropic-messages":
        assert all(item["thinking"] is True for item in details)
    else:
        assert all(item["generate_content"] is True for item in details)
    directory_request = directory_opener.calls[0][0]
    directory_headers = {name.lower(): value for name, value in directory_request.header_items()}
    assert directory_headers[
        "x-api-key" if protocol == "anthropic-messages" else "x-goog-api-key"
    ] == "fake-native-key"

    resolved = resolve_team_model_routes(asdict(cold_config), cold_team_config)
    template_binding = _binding(fallback=True)
    binding_roles = []
    for template in template_binding["roles"]:
        selected = next(item for item in resolved if item["role_id"] == template["role_id"])
        configured_routes = [selected["primary"], *selected["fallbacks"]]
        template_routes = [template["primary"], *template["fallbacks"]]
        bound_routes = []
        for route_index, configured_route in enumerate(configured_routes):
            route_template = template_routes[min(route_index, len(template_routes) - 1)]
            bound_routes.append({
                **route_binding_identity(configured_route),
                "request_options": {},
                "capacity": route_template["capacity"],
                "timeout_seconds": config.timeout,
                "concurrency_limit": 1,
            })
        binding_roles.append({
            **{key: value for key, value in template.items() if key not in {"primary", "fallbacks"}},
            "primary": bound_routes[0],
            "fallbacks": bound_routes[1:],
        })
    payload = {key: value for key, value in template_binding.items() if key != "binding_hash"}
    binding = build_team_binding({**payload, "roles": binding_roles})

    records = TeamRecordStore(records_root, profile_lease=records_lease)
    records.put_binding(binding)
    budget = BudgetStore(budget_root / "model-budget.sqlite3", profile_lease=budget_lease)
    budget.register_grant(BudgetGrant(
        _GRANT_ID, _GRANT_VERSION, _ACCOUNT, BudgetKind.MODEL, "CONTROLLED_UNITS",
        Decimal("100"), Decimal("1"), 100, 512, 100_000,
    ))
    route_clients = {}
    qualifications = []
    for role in binding["roles"]:
        for route_index, route in enumerate([role["primary"], *role["fallbacks"]]):
            route_digest = digest(route)
            if route_digest in route_clients:
                continue
            route_capability = replace(
                capability,
                config=replace(
                    capability.config,
                    quick_model=route["requested_model_id"],
                    deep_model=route["requested_model_id"],
                ),
            )
            route_clients[route_digest] = route_capability.create_role_usage_client(
                route,
                store=budget,
                grant_id=_GRANT_ID,
                grant_version=_GRANT_VERSION,
                account_id=_ACCOUNT,
                usage_profile_lease=budget_lease,
                usage_policy_source_config={"team_role_routes": binding["roles"]},
            )
            if role["role_id"] == "market_analyst" and route_index == 0:
                openers[route["requested_model_id"]] = _FailingOpener()
            else:
                openers.setdefault(route["requested_model_id"], _RoleAwareNativeOpener())
            qualifications.append(CapacityQualification.for_bound_route(route, _counter))

    router = TrustedTeamRoleRouter(
        binding=binding,
        record_store=records,
        route_clients=route_clients,
        capacity_registry=TrustedCapacityRegistry(qualifications),
        clock=lambda: ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK"),
        clock_ready=lambda: True,
    )
    completions = {}
    for role in binding["roles"]:
        role_messages = [
            {"role": "system", "content": f"ROLE_ID::{role['role_id']} Return JSON only."},
            {"role": "user", "content": "Use the frozen controlled input."},
        ]
        request, _preflight = _create_request(
            binding, records, router, role_id=role["role_id"],
            request_id="saved-native-chain",
            messages=role_messages,
        )
        completions[role["role_id"]] = router.complete_role(
            role["role_id"], request["request_id"], role_messages, _RESPONSE_FORMAT,
        )

    cold_records = TeamRecordStore(records_root, profile_lease=records_lease)
    durable = cold_records.list_requests(binding["run_id"])
    assert len(durable) == len(MODEL_ROLE_IDS)
    assert {row["request"]["role_id"] for row in durable} == set(MODEL_ROLE_IDS)
    for row in durable:
        role_id = row["request"]["role_id"]
        assert row["result"]["status"] == "SUCCEEDED"
        assert json.loads(row["result"]["response_content"]) == {"role": role_id}
        assert row["attempts"][-1]["result"]["input_tokens"] == 12
        assert row["attempts"][-1]["result"]["output_tokens"] == 5
        assert row["attempts"][-1]["result"]["reserved_cost"] == "1"
        assert completions[role_id].receipt.reserved_cost == Decimal("1")
        assert completions[role_id].receipt.content == row["result"]["response_content"]

    market = next(row for row in durable if row["request"]["role_id"] == "market_analyst")
    assert [item["start"]["route_index"] for item in market["attempts"]] == [0, 1]
    assert [item["result"]["status"] for item in market["attempts"]] == ["FAILED", "SUCCEEDED"]
    assert [item["result"]["reserved_cost"] for item in market["attempts"]] == ["1", "1"]
    assert market["attempts"][1]["start"]["requested_model_id"] == model_ids[2]
    cold_budget = BudgetStore(budget_root / "model-budget.sqlite3", profile_lease=budget_lease)
    usage = cold_budget.state(_GRANT_ID)
    assert usage.used_calls == len(MODEL_ROLE_IDS) + 1
    assert usage.reserved_cost == Decimal(len(MODEL_ROLE_IDS) + 1)
    for row in durable:
        for attempt in row["attempts"]:
            result = attempt["result"]
            reservation = cold_budget.reservation(
                _GRANT_ID, attempt["start"]["attempt_id"],
            )
            assert reservation.reserved_cost == Decimal(result["reserved_cost"])
            assert reservation.status.value == result["status"]
    # The grant records controlled reserved units; provider-billed cost stays unknown.
    assert usage.unknown_cost_calls == usage.used_calls
    usage_status = next(iter(route_clients.values())).budget_status()
    assert usage_status["unknown_cost_calls"] == usage.used_calls
    assert usage_status["actual_cost_total"] is None
    assert usage_status["fee_status"] == "UNKNOWN"
    native_posts = [
        (request, timeout)
        for opener in openers.values()
        for request, timeout in opener.calls
    ]
    assert len(native_posts) == len(MODEL_ROLE_IDS) + 1
    for request, _timeout in native_posts:
        assert request.get_method() == "POST"
        assert request.full_url.endswith("/messages") if protocol == "anthropic-messages" else ":generateContent" in request.full_url
        headers = {name.lower(): value for name, value in request.header_items()}
        assert headers[
            "x-api-key" if protocol == "anthropic-messages" else "x-goog-api-key"
        ] == "fake-native-key"
        assert "Authorization" not in request.headers


def test_preflight_is_network_free_and_unknown_counter_cannot_qualify(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, _clients, openers = _make_router(tmp_path, qualify=False, isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, preflight = _create_request(binding, records, router)

    assert all(not opener.calls for opener in openers.values())
    assert budget.state(_GRANT_ID).used_calls == 0
    assert preflight["routes"][0]["status"] == "REJECTED"
    assert preflight["routes"][0]["reason"] == "ROUTE_POLICY_REJECTED"
    assert preflight["routes"][0]["input_bytes"] > 0

    with pytest.raises(TeamRoleRouterError, match="ROLE_PRIMARY_CAPACITY_UNQUALIFIED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert all(not opener.calls for opener in openers.values())
    assert budget.state(_GRANT_ID).used_calls == 0


@pytest.mark.parametrize(
    ("basis_kind", "context_tokens"),
    (
        ("CONSERVATIVE_UNKNOWN", None),
        ("MANUAL_DECLARED", 8192),
        ("PROVIDER_REPORTED", 8192),
    ),
)
def test_bounded_routes_dispatch_with_fake_transport_without_qualifying_capacity(
    tmp_path, isolated_profile_lease_factory, basis_kind, context_tokens,
):
    binding = _bounded_binding(basis_kind=basis_kind, context_tokens=context_tokens)
    route = binding["roles"][0]["primary"]
    route_hash = digest(route)
    opener = _Opener(content='{"bounded":true}')
    (_binding_value, records, _budget, router, clients, openers) = _make_router(
        tmp_path, binding_override=binding, qualify=False,
        opener_overrides={route_hash: opener},
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    owner, configuration = _install_bounded_owner(binding, clients, router)
    status = owner.inspect_route(
        route, clients[route_hash], configuration_digest=configuration["digest"],
        grant_identity=owner._grant_identity,
    )
    assert status.state == "BOUNDED"
    assert owner.qualification(route_hash) is None

    request, preflight = _create_request(binding, records, router)
    row = preflight["routes"][0]
    assert row["status"] == "BOUNDED"
    assert row["input_tokens"] is None
    assert row["context_tokens"] == context_tokens
    assert row["capacity_basis_kind"] == basis_kind

    completion = router.complete_role(
        "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
    )
    assert completion.receipt.content
    assert len(opener.calls) == 1
    saved = records.list_requests(binding["run_id"])[0]
    assert saved["result"]["status"] == "SUCCEEDED"
    assert saved["request"]["preflight"]["routes"][0]["input_tokens"] is None
    assert saved["attempts"][0]["result"]["input_tokens"] == 12
    assert saved["attempts"][0]["result"]["output_tokens"] == 5
    assert openers[route_hash] is opener


@pytest.mark.parametrize(
    ("status_code", "expected_code"),
    (
        (400, "PROVIDER_REQUEST_REJECTED"),
        (413, "PROVIDER_CONTEXT_LIMIT_EXCEEDED"),
        (429, "PROVIDER_RATE_LIMITED"),
    ),
)
def test_bounded_provider_refusal_fails_durably_without_fabricated_success_or_fallback(
    tmp_path, isolated_profile_lease_factory, status_code, expected_code,
):
    binding = _bounded_binding(fallback=True)
    route = binding["roles"][0]["primary"]
    route_hash = digest(route)
    fallback_route = binding["roles"][0]["fallbacks"][0]
    fallback_hash = digest(fallback_route)
    opener = _StatusOpener(status_code)
    fallback_opener = _Opener()
    (_binding_value, records, _budget, router, clients, openers) = _make_router(
        tmp_path, binding_override=binding, qualify=False,
        opener_overrides={route_hash: opener, fallback_hash: fallback_opener},
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    _owner, _configuration = _install_bounded_owner(binding, clients, router)
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "BOUNDED"

    with pytest.raises(TeamRoleRouterError, match=expected_code):
        router.complete_role(
            "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
        )

    assert len(opener.calls) == 1
    assert not fallback_opener.calls
    assert openers[fallback_hash] is fallback_opener
    saved = records.list_requests(binding["run_id"])[0]
    assert saved["result"]["status"] == "FAILED"
    assert saved["result"]["error_code"] == expected_code
    assert saved["result"]["response_content"] is None
    assert saved["attempts"][0]["result"]["error_code"] == expected_code


def test_bounded_actual_context_overage_receipt_retains_provider_usage(tmp_path, isolated_profile_lease_factory):
    binding = _bounded_binding(basis_kind="MANUAL_DECLARED", context_tokens=16)
    route = binding["roles"][0]["primary"]
    route_hash = digest(route)
    opener = _Opener(input_tokens=12, output_tokens=5)
    (_binding_value, records, _budget, router, clients, _openers) = _make_router(
        tmp_path, binding_override=binding, qualify=False,
        opener_overrides={route_hash: opener},
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    _install_bounded_owner(binding, clients, router)
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "BOUNDED"

    with pytest.raises(TeamRoleRouterError, match="ACTUAL_CONTEXT_CAPACITY_EXCEEDED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    saved = records.list_requests(binding["run_id"])[0]
    attempt = saved["attempts"][0]["result"]
    assert saved["result"]["status"] == "FAILED"
    assert saved["result"]["error_code"] == "ACTUAL_CONTEXT_CAPACITY_EXCEEDED"
    assert attempt["status"] == "FAILED"
    assert attempt["input_tokens"] == 12
    assert attempt["output_tokens"] == 5
    assert attempt["response_content"] is None


def test_bounded_owner_revocation_after_preflight_prevents_transport_dispatch(
    tmp_path, isolated_profile_lease_factory,
):
    binding = _bounded_binding()
    route = binding["roles"][0]["primary"]
    route_hash = digest(route)
    opener = _Opener()
    (_binding_value, records, _budget, router, clients, _openers) = _make_router(
        tmp_path, binding_override=binding, qualify=False,
        opener_overrides={route_hash: opener},
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    owner, _configuration = _install_bounded_owner(binding, clients, router)
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "BOUNDED"

    owner.revoke_route(route_hash)
    with pytest.raises(TeamRoleRouterError, match="CAPACITY_BOUNDED_POLICY_REVOKED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    assert opener.calls == []
    saved = records.list_requests(binding["run_id"])[0]
    assert saved["result"]["status"] == "FAILED"
    assert saved["result"]["error_code"] == "CAPACITY_BOUNDED_POLICY_REVOKED"


def test_router_import_is_the_checked_out_source_file():
    expected = Path(__file__).resolve().parents[1] / "src" / "aq_next" / "research" / "team_router.py"
    assert Path(imported_team_router.__file__).resolve() == expected


def test_router_can_be_prepared_before_binding_write_but_rejects_consumption_until_durable(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, persist_binding=False,
    isolated_profile_lease_factory=isolated_profile_lease_factory)

    assert router.record_store is records
    with pytest.raises(TeamRoleRouterError, match="TEAM_BINDING_NOT_DURABLE"):
        router.preflight("market_analyst", "not-durable", _MESSAGES, _RESPONSE_FORMAT)
    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())

    # Runtime may now finish its ordered binding commit and use this same router.
    records.put_binding(binding)
    preflight = router.preflight("market_analyst", "durable-after-construction", _MESSAGES, _RESPONSE_FORMAT)
    assert preflight["routes"][0]["status"] == "QUALIFIED"
    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


@pytest.mark.parametrize(("capacity_mode", "invalid_role", "invalid_output"), [
    ("qualified", None, None),
    ("bounded", None, None),
    ("bounded_without_owner", None, None),
    ("bounded_revoked", None, None),
    ("qualified", "market_analyst", "hidden_citation"),
    ("qualified", "market_analyst", "duplicate_citation"),
    ("qualified", "market_analyst", "duplicate_field"),
    ("qualified", "counter_reviewer", "wrong_instrument"),
    ("qualified", "synthesizer", "unknown_counter_index"),
    ("qualified", "synthesizer", "duplicate_counter_index"),
])
def test_frozen_team_v2_runner_and_router_share_store_with_fake_opener(
    tmp_path, *, isolated_profile_lease_factory, capacity_mode, invalid_role, invalid_output,
):
    evidence = _team_evidence()
    task = _team_task(evidence)
    original_binding = _team_binding(task, evidence)
    binding_payload = {key: value for key, value in original_binding.items() if key != "binding_hash"}
    endpoint = "http://127.0.0.1:9944/v1"
    for role in binding_payload["roles"]:
        route = role["primary"]
        route["endpoint_identity"] = endpoint
        route["deployment"] = "USER_CONFIGURED_LOCAL"
        route["credential_ref"] = "CONTROLLED_TEST_CREDENTIAL_REF"
        route["request_options"] = {}
        if capacity_mode != "qualified":
            route["capacity"].update(
                admission_mode="BOUNDED",
                max_input_bytes=64_000,
                capacity_basis={"kind": "MANUAL_DECLARED", "source_ref": "controlled-bounded-fixture",
                                "observed_at": _TEAM_NOW},
                token_count_method={"method_id": "TOKEN_COUNT_NOT_ESTIMATED",
                                    "source_ref": "controlled-bounded-fixture"},
            )
        route["public_connection_digest"] = public_connection_digest(
            provider_id=route["provider_id"], endpoint=endpoint, protocol=route["protocol"],
            deployment=route["deployment"], credential_ref=route["credential_ref"],
        )
    binding = build_team_binding(binding_payload)
    records = TeamRecordStore(tmp_path / "runner-team-store", profile_lease=isolated_profile_lease_factory(tmp_path / "runner-team-store"))
    route = binding["roles"][0]["primary"]
    route_digest = digest(route)
    grant = binding["usage_grant"]
    budget = BudgetStore(tmp_path / "runner-budget" / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "runner-budget" / "model-budget.sqlite3", parent=True))
    budget.register_grant(BudgetGrant(
        grant["grant_id"], grant["version"], grant["account_id"], BudgetKind.MODEL,
        "TEST_UNITS", Decimal("100"), Decimal("1"), 100,
        route["capacity"]["output_tokens"], route["capacity"]["max_input_bytes"],
    ))
    opener = _TeamRoleOpener(task)

    if invalid_role is not None:
        def response(role, messages, request_task):
            content = _team_response(role, messages, request_task)
            if role != invalid_role:
                return content
            payload = json.loads(content)
            if invalid_output == "hidden_citation":
                payload["evidence_refs"] = [next(ref for ref in task.evidence_refs if ref.startswith("financial:"))]
            elif invalid_output == "duplicate_citation":
                payload["evidence_refs"] *= 2
            elif invalid_output == "duplicate_field":
                return '{"direction":"ABSTAIN",' + content[1:]
            elif invalid_output == "wrong_instrument":
                payload["instrument_id"] = None
            elif invalid_output == "unknown_counter_index":
                payload["intents"][0]["counter_evidence_refs"] = [999]
            else:
                assert invalid_output == "duplicate_counter_index"
                payload["intents"][0]["counter_evidence_refs"] *= 2
            return json.dumps(payload)

        opener.response = response
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url=endpoint,
        quick_model=route["requested_model_id"], deep_model=route["requested_model_id"],
        protocol=route["protocol"], deployment=route["deployment"],
        api_key_ref=route["credential_ref"], timeout=route["timeout_seconds"],
        max_retries=0, max_output_tokens=route["capacity"]["output_tokens"],
        max_input_bytes=route["capacity"]["max_input_bytes"], compatibility_profile="CONTROLLED_TEST",
    )
    client = BudgetedModelClient(
        store=budget, grant_id=grant["grant_id"], provider_config=config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"]),
        request_worst_cost=Decimal("1"), max_output_tokens=route["capacity"]["output_tokens"],
        timeout_seconds=route["timeout_seconds"], max_response_bytes=route["capacity"]["max_response_bytes"],
        opener=opener,
    )
    reading_time = datetime.fromisoformat(_TEAM_NOW)
    router = TrustedTeamRoleRouter(
        binding=binding,
        record_store=records,
        route_clients={route_digest: client},
        capacity_registry=TrustedCapacityRegistry([
            CapacityQualification.for_bound_route(route, _counter),
        ] if capacity_mode == "qualified" else []),
        clock=lambda: ClockReading(reading_time, reading_time, "CONTROLLED_TEST_CLOCK"),
        clock_ready=lambda: True,
    )
    assert records.get_binding(binding["run_id"]) is None
    assert router.record_store is records
    runner = ResearchTeamRunner(
        role_spec_version=ROLE_SPEC_VERSION, record_store=records, role_router=router,
    )

    if capacity_mode in {"bounded", "bounded_revoked"}:
        owner, _configuration = _install_bounded_owner(binding, {route_digest: client}, router)
        assert owner.qualification(route_digest) is None
        if capacity_mode == "bounded_revoked":
            owner.revoke_all()
    if capacity_mode in {"bounded_without_owner", "bounded_revoked"}:
        with pytest.raises(ResearchTeamError, match=TEAM_ROLE_CAPACITY_UNAVAILABLE):
            runner.run(
                task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
                now=_TEAM_NOW, completion_clock=lambda: _TEAM_DONE, local_projection=None,
                team_binding=binding,
            )
        assert not opener.calls
        assert budget.state(grant["grant_id"]).used_calls == 0
        journal = records.list_requests(binding["run_id"])
        assert len(journal) == 1
        assert journal[0]["request"]["status"] == "PREFLIGHT_FAILED"
        return
    if invalid_role is not None:
        with pytest.raises(ResearchTeamError, match=TEAM_ROLE_OUTPUT_INVALID):
            runner.run(
                task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
                now=_TEAM_NOW, completion_clock=lambda: _TEAM_DONE, local_projection=None,
                team_binding=binding,
            )

        journals = records.list_requests(binding["run_id"])
        journal = next(row for row in journals if row["request"]["role_id"] == invalid_role)
        assert journal["result"]["status"] == "FAILED"
        assert journal["result"]["selected_attempt_id"] is None
        assert journal["result"]["error_code"] == ROLE_OUTPUT_INVALID
        failed = journal["attempts"][0]["result"]
        assert failed["status"] == "FAILED" and failed["response_content"] is None
        assert budget.reservation(grant["grant_id"], failed["attempt_id"]).status is ReservationStatus.SUCCEEDED
        assert len(opener.calls) == MODEL_ROLE_IDS.index(invalid_role) + 1
        saved_run = records.list_runs()[-1]
        assert saved_run["status"] == RUN_FAILED and saved_run["intent_actions"] == []
        return

    result = runner.run(
        task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
        now=_TEAM_NOW, completion_clock=lambda: _TEAM_DONE, local_projection=None,
        team_binding=binding,
    )

    assert result.run_record.status == RUN_COMPLETED
    assert len(opener.calls) == len(MODEL_ROLE_IDS)
    assert budget.state(grant["grant_id"]).used_calls == len(MODEL_ROLE_IDS)
    assert records.get_binding(binding["run_id"]) == binding
    journals = records.list_requests(binding["run_id"])
    assert len(journals) == len(MODEL_ROLE_IDS)
    assert all(row["attempts"][0]["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
               for row in journals)
    expected_status = "BOUNDED" if capacity_mode == "bounded" else "QUALIFIED"
    assert all(row["request"]["preflight"]["routes"][0]["status"] == expected_status for row in journals)
    runner.finalize_run(result.run_record, "controlled-completed-team-result")
    from aq_next.research.team_runtime import verify_completed_team_run

    reopened = TeamRecordStore(records.path.parent, profile_lease=records._profile_lease)
    verify_completed_team_run(
        reopened, task=task, result_id="controlled-completed-team-result",
        team_run_id=binding["run_id"], binding_hash=binding["binding_hash"],
        snapshot_hash=evidence["snapshot_hash"],
        runtime_identity={key: binding[key] for key in (
            "account_id", "profile_id", "account_profile_binding_id",
        )}, intents=result.intents,
    )


def test_complete_role_rechecks_exact_durable_binding_before_dispatch(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, clients, openers = _make_router(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    changed_payload = {key: value for key, value in binding.items() if key != "binding_hash"}
    changed_payload["task_payload_digest"] = "e" * 64
    changed_binding = build_team_binding(changed_payload)
    changed_router = TrustedTeamRoleRouter(
        binding=changed_binding,
        record_store=records,
        route_clients=clients,
        capacity_registry=router._capacity_registry,
        clock=lambda: ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK"),
        clock_ready=lambda: True,
    )

    assert changed_router.record_store is records
    with pytest.raises(TeamRoleRouterError, match="TEAM_BINDING_NOT_DURABLE"):
        changed_router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    assert records.list_requests(binding["run_id"])[0]["attempts"] == ()
    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_configured_route_factory_binds_existing_grant_and_exact_model(tmp_path, *, isolated_profile_lease_factory):
    budget = BudgetStore(tmp_path / "factory-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "factory-budget.sqlite3", parent=True))
    original_grant = BudgetGrant(
        _GRANT_ID, _GRANT_VERSION, _ACCOUNT, BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("100"), Decimal("1"), 100, 512, 100_000,
    )
    budget.register_grant(original_grant)
    endpoint = "http://127.0.0.1:9920/v1"
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url=endpoint,
        quick_model="model.quick",
        deep_model="model.deep",
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_LOCAL",
        api_key_ref="controlled-credential-ref",
        max_output_tokens=512,
        max_input_bytes=100_000,
        reasoning_effort="medium",
    )
    capability = ConfiguredModelCapability(config=config, api_key="")
    route = _route(
        "model.quick", endpoint=endpoint, provider=capability.provider_id,
    )
    route["request_options"] = {"reasoning_effort": "medium"}
    owner_source_config = {"team_role_routes": [
        {"role_id": role_id, "primary": dict(route), "fallbacks": []}
        for role_id in MODEL_ROLE_IDS
    ]}
    budget.ensure_model_usage_grant(
        _GRANT_ID, _GRANT_VERSION, _ACCOUNT,
        source_config=owner_source_config,
        max_output_tokens=64,
        max_input_bytes=100_000,
    )
    client = capability.create_role_usage_client(
        route, store=budget, grant_id=_GRANT_ID, grant_version=_GRANT_VERSION, account_id=_ACCOUNT,
        usage_policy_source_config=owner_source_config,
    )

    assert client.model_id == "model.quick"
    assert client.endpoint_identity == endpoint
    assert client.usage_grant_identity == (_GRANT_ID, _GRANT_VERSION, _ACCOUNT, BudgetKind.MODEL)
    assert dict(client.request_options) == {"reasoning_effort": "medium"}
    assert budget.state(_GRANT_ID).used_calls == 0
    assert budget.grant(_GRANT_ID).canonical() == original_grant.canonical()

    with pytest.raises(ConfiguredModelError, match="ROLE_ROUTE_BINDING_MISMATCH"):
        capability.create_role_usage_client(
            {**route, "requested_model_id": "unbound.model"}, store=budget, grant_id=_GRANT_ID,
            grant_version=_GRANT_VERSION, account_id=_ACCOUNT,
            usage_policy_source_config=owner_source_config,
        )
    with pytest.raises(ConfiguredModelError, match="ROLE_USAGE_GRANT_BINDING_MISMATCH"):
        capability.create_role_usage_client(
            route, store=budget, grant_id=_GRANT_ID, grant_version=2, account_id=_ACCOUNT,
            usage_policy_source_config=owner_source_config,
        )

    limited_test_store = BudgetStore(
        tmp_path / "limited-test-budget.sqlite3",
        profile_lease=isolated_profile_lease_factory(tmp_path / "limited-test-budget.sqlite3", parent=True),
    )
    limited_test_store.register_grant(BudgetGrant(
        "limited-test-model", _GRANT_VERSION, _ACCOUNT, BudgetKind.MODEL, "TEST_UNITS",
        Decimal("100"), Decimal("1"), 100, 512, 100_000,
    ))
    with pytest.raises(BudgetedProviderError) as test_unlimited_bypass:
        capability.create_role_usage_client(
            route, store=limited_test_store, grant_id="limited-test-model",
            grant_version=_GRANT_VERSION, account_id=_ACCOUNT,
        )
    assert test_unlimited_bypass.value.code == "TEST_BUDGET_ENFORCEMENT_REQUIRED"
    assert limited_test_store.state("limited-test-model").used_calls == 0


def test_success_persists_actual_start_before_send_and_replays_without_dispatch(tmp_path, *, isolated_profile_lease_factory):
    holder = {}

    def assert_start_before_send(_request):
        journal = holder["records"].list_requests(holder["binding"]["run_id"])[0]
        assert len(journal["attempts"]) == 1
        assert journal["attempts"][0]["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
        assert journal["attempts"][0]["result"] is None

    probe = _Opener(before_response=assert_start_before_send)
    binding, records, budget, router, clients, _openers = _make_router(
        tmp_path, opener_overrides={digest(_binding()["roles"][0]["primary"]): probe},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    holder.update(binding=binding, records=records)
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "QUALIFIED"

    first = router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    journal = records.list_requests(binding["run_id"])[0]
    start = journal["attempts"][0]["start"]
    result = journal["attempts"][0]["result"]
    expected_attempt = f"{request['request_id']}:route:0:{start['route_digest'][:16]}"
    wire = json.dumps(start["wire_body"], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")

    assert start["attempt_id"] == expected_attempt
    assert sha256(wire).hexdigest() == start["body_digest"]
    assert json.loads(wire)["messages"] == _MESSAGES
    assert result["status"] == "SUCCEEDED"
    assert result["response_reported_model"] == "backend:model.quick"
    assert result["response_model_source"] == "PROVIDER_RESPONSE_FIELD"
    assert result["response_model_verified"] is False
    assert first.logical_request_id == request["request_id"]
    assert first.selected_attempt_id == expected_attempt
    assert first.receipt.request_id == expected_attempt
    assert clients[start["route_digest"]].reservation(expected_attempt).payload_hash == start[
        "budget_request_identity_hash"
    ]
    assert budget.state(_GRANT_ID).used_calls == 1

    replay = router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert replay.receipt.cached is True
    assert replay.selected_attempt_id == first.selected_attempt_id
    assert len(probe.calls) == 1
    assert budget.state(_GRANT_ID).used_calls == 1


@pytest.mark.parametrize("interrupted", [False, True])
def test_semantic_rejection_preserves_paid_response_and_never_selects_or_repolls(
    tmp_path, monkeypatch, interrupted, *, isolated_profile_lease_factory,
):
    template = _binding(fallback=True)
    primary_digest = digest(template["roles"][0]["primary"])
    fallback_digest = digest(template["roles"][0]["fallbacks"][0])
    raw = '{"ok":false}'
    primary, fallback = _Opener(content=raw), _Opener()
    discovery_calls = []
    binding, records, budget, router, clients, _openers = _make_router(
        tmp_path, fallback=True, opener_overrides={primary_digest: primary, fallback_digest: fallback},
        on_configured_routes_exhausted=lambda *args: discovery_calls.append(args),
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    calls = []

    def reject(content):
        calls.append(content)
        return False

    def complete():
        return router.complete_role(
            "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
            validate_output=reject,
        )

    cached = []
    if interrupted:
        def interrupt(_attempt_result):
            raise RuntimeError("test stops before TeamStore writes the attempt result")

        with monkeypatch.context() as context:
            context.setattr(records, "put_attempt_result", interrupt)
            with pytest.raises(RuntimeError, match="test stops before TeamStore writes"):
                complete()
        before = records.list_requests(binding["run_id"])[0]
        assert before["result"] is None and before["attempts"][0]["result"] is None
        interrupted_start = before["attempts"][0]["start"]
        transport = budget.reservation(_GRANT_ID, interrupted_start["attempt_id"])
        assert transport.status is ReservationStatus.SUCCEEDED and transport.output == raw

        original = clients[primary_digest].complete_with_metadata

        def observe_cache(*args, **kwargs):
            envelope = original(*args, **kwargs)
            cached.append(envelope.receipt.cached)
            return envelope

        monkeypatch.setattr(clients[primary_digest], "complete_with_metadata", observe_cache)

    with pytest.raises(TeamRoleRouterError, match=f"^{ROLE_OUTPUT_INVALID}$"):
        complete()

    journal = records.list_requests(binding["run_id"])[0]
    assert len(journal["attempts"]) == 1
    attempt = journal["attempts"][0]["result"]
    assert journal["result"]["status"] == "FAILED"
    assert journal["result"]["selected_attempt_id"] is None
    assert journal["result"]["error_code"] == ROLE_OUTPUT_INVALID
    assert attempt["status"] == "FAILED" and attempt["response_content"] is None
    assert attempt["error_code"] == ROLE_OUTPUT_INVALID
    assert attempt["output_tokens"] == 5 and Decimal(attempt["reserved_cost"]) == Decimal("1")
    assert attempt["input_tokens"] == (None if interrupted else 12)
    reservation = budget.reservation(_GRANT_ID, attempt["attempt_id"])
    assert reservation.status is ReservationStatus.SUCCEEDED and reservation.output == raw
    assert cached == ([True] if interrupted else [])
    assert calls == ([raw, raw] if interrupted else [raw])

    with pytest.raises(TeamRoleRouterError, match=f"^{ROLE_OUTPUT_INVALID}$"):
        complete()
    assert records.list_requests(binding["run_id"])[0] == journal
    assert len(primary.calls) == budget.state(_GRANT_ID).used_calls == 1
    assert not fallback.calls and not discovery_calls


def test_v2_wire_citation_uniqueness_does_not_erase_distinct_alias_spellings():
    task = _team_task(_team_evidence())
    instrument = task.instrument_ids[0]
    canonical_ref = f"instrument:{instrument}"
    payload = {
        "role_id": "market_analyst", "instrument_id": instrument, "direction": "HOLD",
        "rationale": "No change", "evidence_refs": ["E1", canonical_ref],
        "invalidation_conditions": ["new contrary evidence"],
    }
    result = ResearchTeamRunner._parse_analysis(
        json.dumps(payload), role_id="market_analyst", task=task, allowed_refs={canonical_ref},
        resolve=lambda refs: tuple(canonical_ref if ref == "E1" else ref for ref in refs),
        expected_instrument_id=instrument,
    )
    assert result["evidence_refs"] == [canonical_ref, canonical_ref]


@pytest.mark.parametrize("terminal_written", [False, True])
def test_semantic_revalidation_never_rewrites_historical_success(
    tmp_path, monkeypatch, terminal_written, *, isolated_profile_lease_factory,
):
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    args = ("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    if terminal_written:
        router.complete_role(*args)
    else:
        def interrupt(_terminal):
            raise RuntimeError("test stops before terminal selection")

        with monkeypatch.context() as context:
            context.setattr(records, "put_request_result", interrupt)
            with pytest.raises(RuntimeError, match="test stops before terminal selection"):
                router.complete_role(*args)
    before = records.list_requests(binding["run_id"])[0]
    assert (before["result"] is not None) is terminal_written
    assert before["attempts"][0]["result"]["status"] == "SUCCEEDED"
    checks = []

    def reject(content):
        checks.append(content)
        return False

    with pytest.raises(TeamRoleRouterError, match=f"^{ROLE_OUTPUT_INVALID}$"):
        router.complete_role(*args, validate_output=reject)

    assert checks == [before["attempts"][0]["result"]["response_content"]]
    assert records.list_requests(binding["run_id"])[0] == before
    assert sum(len(opener.calls) for opener in openers.values()) == budget.state(_GRANT_ID).used_calls == 1


def test_validator_unavailable_leaves_paid_response_pending_for_validation_only(
    tmp_path, *, isolated_profile_lease_factory,
):
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, fallback=True, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    args = ("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    def unavailable(_content):
        raise RuntimeError("internal validator detail not suitable for the journal")

    with pytest.raises(TeamRoleRouterError, match=f"^{ROLE_OUTPUT_VALIDATION_UNAVAILABLE}$"):
        router.complete_role(*args, validate_output=unavailable)
    before = records.list_requests(binding["run_id"])[0]
    assert before["result"] is None and before["attempts"][0]["result"] is None
    paid = budget.reservation(_GRANT_ID, before["attempts"][0]["start"]["attempt_id"])
    assert paid.status is ReservationStatus.SUCCEEDED

    resumed = router.complete_role(*args, validate_output=lambda content: content == paid.output)
    assert resumed.receipt.cached and resumed.receipt.content == paid.output
    assert sum(len(opener.calls) for opener in openers.values()) == budget.state(_GRANT_ID).used_calls == 1


def test_semantic_failure_after_indeterminate_attempt_keeps_both_outcomes(
    tmp_path, *, isolated_profile_lease_factory,
):
    template = _binding(fallback=True)
    primary_digest = digest(template["roles"][0]["primary"])
    fallback_digest = digest(template["roles"][0]["fallbacks"][0])
    primary, fallback = _TimeoutOpener(), _Opener()
    discovery_calls = []
    binding, records, budget, router, _clients, _openers = _make_router(
        tmp_path, fallback=True, opener_overrides={primary_digest: primary, fallback_digest: fallback},
        on_configured_routes_exhausted=lambda *args: discovery_calls.append(args),
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    args = ("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    with pytest.raises(TeamRoleRouterError, match=f"^{ROLE_OUTPUT_INVALID}$"):
        router.complete_role(*args, validate_output=lambda _content: False)
    before = records.list_requests(binding["run_id"])[0]
    assert before["result"] is None
    assert [(row["result"]["status"], row["result"]["error_code"]) for row in before["attempts"]] == [
        ("INDETERMINATE", "TIMEOUT"), ("FAILED", ROLE_OUTPUT_INVALID),
    ]

    with pytest.raises(TeamRoleRouterError, match=f"^{ROLE_OUTPUT_INVALID}$"):
        router.complete_role(*args, validate_output=lambda _content: False)
    assert records.list_requests(binding["run_id"])[0] == before
    assert len(primary.calls) == len(fallback.calls) == 1
    assert budget.state(_GRANT_ID).used_calls == 2 and not discovery_calls


def test_changed_logical_payload_is_rejected_before_start_or_reservation(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, _clients, openers = _make_router(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    changed = [*list(_MESSAGES[:-1]), {"role": "user", "content": "changed after preflight"}]

    with pytest.raises(TeamRoleRouterError, match="TEAM_REQUEST_BINDING_MISMATCH"):
        router.complete_role("market_analyst", request["request_id"], changed, _RESPONSE_FORMAT)
    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())
    assert records.list_requests(binding["run_id"])[0]["attempts"] == ()


def test_measured_full_body_that_exceeds_context_is_rejected(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, counter_function=lambda _wire: 8192,
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, preflight = _create_request(binding, records, router)

    assert preflight["routes"][0]["status"] == "REJECTED"
    assert preflight["routes"][0]["reason"] == "TOKEN_CONTEXT_EXCEEDED"
    with pytest.raises(TeamRoleRouterError, match="ROLE_PRIMARY_CAPACITY_UNQUALIFIED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_revoked_shared_grant_stops_before_start_or_network(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, _clients, openers = _make_router(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    budget.revoke_grant(_GRANT_ID)

    with pytest.raises(TeamRoleRouterError, match="GRANT_REVOKED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert records.list_requests(binding["run_id"])[0]["attempts"] == ()
    assert all(not opener.calls for opener in openers.values())


def test_durable_unfinished_start_blocks_duplicate_send_after_restart(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, clients, openers = _make_router(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, preflight = _create_request(binding, records, router)
    route = binding["roles"][0]["primary"]
    route_digest = digest(route)
    client = clients[route_digest]
    prepared = client.prepare_request(_MESSAGES, response_format=_RESPONSE_FORMAT)
    attempt_id = f"{request['request_id']}:route:0:{route_digest[:16]}"
    records.put_attempt_started_v2_once({
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/2",
        "attempt_id": attempt_id,
        "request_id": request["request_id"],
        "run_id": binding["run_id"],
        "task_id": binding["task_id"],
        "binding_hash": binding["binding_hash"],
        "role_id": "market_analyst",
        "route_index": 0,
        "route_digest": route_digest,
        "provider_id": route["provider_id"],
        "requested_model_id": route["requested_model_id"],
        "created_at": "2026-10-04T10:30:00+08:00",
        "wire_body": json.loads(prepared.wire_bytes.decode("utf-8")),
        "body_digest": prepared.body_digest,
        "budget_request_identity_hash": prepared.budget_request_identity_hash,
    })

    with pytest.raises(TeamRoleRouterError, match="REQUEST_IN_PROGRESS"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    with pytest.raises(BudgetedProviderError, match="RESERVATION_NOT_FOUND"):
        budget.reservation(_GRANT_ID, attempt_id)
    assert all(not opener.calls for opener in openers.values())
    assert len(records.list_requests(binding["run_id"])[0]["attempts"]) == 1


def test_tampered_start_body_digest_is_rejected_before_dispatch(tmp_path, *, isolated_profile_lease_factory):
    binding, records, budget, router, clients, openers = _make_router(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    route = binding["roles"][0]["primary"]
    route_digest = digest(route)
    client = clients[route_digest]
    prepared = client.prepare_request(_MESSAGES, response_format=_RESPONSE_FORMAT)
    attempt_id = f"{request['request_id']}:route:0:{route_digest[:16]}"
    bad = {
        "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/2",
        "attempt_id": attempt_id,
        "request_id": request["request_id"],
        "run_id": binding["run_id"],
        "task_id": binding["task_id"],
        "binding_hash": binding["binding_hash"],
        "role_id": "market_analyst",
        "route_index": 0,
        "route_digest": route_digest,
        "provider_id": route["provider_id"],
        "requested_model_id": route["requested_model_id"],
        "created_at": "2026-10-04T10:30:00+08:00",
        "wire_body": json.loads(prepared.wire_bytes.decode("utf-8")),
        "body_digest": "0" * 64,
        "budget_request_identity_hash": prepared.budget_request_identity_hash,
    }
    with pytest.raises(ValueError, match="TEAM_REQUEST_ATTEMPT_BODY_DIGEST_MISMATCH"):
        records.put_attempt_started_v2_once(bad)
    assert records.list_requests(binding["run_id"])[0]["attempts"] == ()
    assert budget.state(_GRANT_ID).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_fallback_requires_and_records_durable_primary_failure(tmp_path, *, isolated_profile_lease_factory):
    binding = _binding(fallback=True)
    primary_digest = digest(binding["roles"][0]["primary"])
    fallback_digest = digest(binding["roles"][0]["fallbacks"][0])
    failing = _FailingOpener()
    fallback = _Opener(content="{\"fallback\":true}")
    discovery_calls = []
    binding, records, _budget, router, _clients, openers = _make_router(
        tmp_path,
        fallback=True,
        opener_overrides={primary_digest: failing, fallback_digest: fallback},
        on_configured_routes_exhausted=lambda *args: discovery_calls.append(args),
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, preflight = _create_request(binding, records, router)
    assert [row["status"] for row in preflight["routes"]] == ["QUALIFIED", "QUALIFIED"]

    completion = router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    journal = records.list_requests(binding["run_id"])[0]

    assert [row["start"]["route_index"] for row in journal["attempts"]] == [0, 1]
    assert journal["attempts"][0]["result"]["status"] == "FAILED"
    assert journal["attempts"][0]["result"]["fallback_reason"] is None
    assert journal["attempts"][0]["result"]["error_code"] == "HTTP_ERROR"
    assert journal["attempts"][1]["result"]["fallback_reason"] == "HTTP_ERROR"
    assert completion.selected_attempt_id == journal["attempts"][1]["start"]["attempt_id"]
    assert json.loads(failing.calls[0][0].data)["model"] == "model.quick"
    assert json.loads(fallback.calls[0][0].data)["model"] == "model.fallback"
    assert [len(failing.calls), len(fallback.calls)] == [1, 1]
    assert discovery_calls == []
    assert all(len(opener.calls) == 0 for key, opener in openers.items()
               if key not in {primary_digest, fallback_digest})


def test_model_directory_fallback_joins_next_factory_run_only_after_configured_chain_fails(
    tmp_path, *, isolated_profile_lease_factory,
):
    from aq_next.providers.model_fallback_discovery import route_service_digest
    from aq_next.research.team_factory import PaperTeamRunnerFactory

    evidence = _team_evidence()
    first_task = _team_task(evidence)
    second_task = replace(first_task, task_id="task-v2-fallback-next")
    point = datetime.fromisoformat(_TEAM_NOW)
    clock = lambda: ClockReading(point, point, "CONTROLLED_TEST_CLOCK")

    template = _binding(fallback=True)
    primary_digest = digest(template["roles"][0]["primary"])
    configured_fallback_digest = digest(template["roles"][0]["fallbacks"][0])
    primary_failure = _FailingOpener()
    configured_failure = _FailingOpener()
    _ignored_binding, records, budget, static_router, clients, _openers = _make_router(
        tmp_path,
        fallback=True,
        opener_overrides={
            primary_digest: primary_failure,
            configured_fallback_digest: configured_failure,
        },
        clock_function=clock,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )

    base_configuration = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/4",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "account_id": _ACCOUNT,
        "model_grant_id": _GRANT_ID,
        "model_grant_version": _GRANT_VERSION,
        "model_account_id": _ACCOUNT,
        "strategy_version": "strategy@controlled",
        "digest": "e" * 64,
        "team_role_routes": [{
            "role_id": row["role_id"], "primary": row["primary"],
            "fallbacks": list(row["fallbacks"]),
        } for row in template["roles"]],
    }
    profile_dir = tmp_path / "team-profile"
    identity = {
        "account_id": _ACCOUNT,
        "profile_id": "paper-profile:controlled",
        "account_profile_binding_id": "paper-account-profile:controlled",
    }
    grant_identity = (_GRANT_ID, _GRANT_VERSION, _ACCOUNT, BudgetKind.MODEL)
    base_factory = PaperTeamRunnerFactory(
        profile_dir=profile_dir,
        configuration=base_configuration,
        record_store=records,
        route_clients=clients,
        capacity_registry=static_router._capacity_registry,
        clock=clock,
        clock_ready=lambda: True,
    )
    discovery_requests = []
    discovered_openers = []

    class ControlledCapacityOwner:
        def __init__(self):
            self.revoked = False

        def revoke_all(self):
            self.revoked = True

    def build_discovered_factory(
        *, profile_lease, trusted_runtime_identity, model_grant_identity,
        model_budget_store,
    ):
        assert profile_lease is records._profile_lease
        assert trusted_runtime_identity == identity
        assert model_grant_identity == grant_identity
        assert model_budget_store is budget
        discovery_requests.append("after-static-route-failure")
        expanded_configuration = json.loads(json.dumps(base_configuration))
        expanded_clients = dict(clients)
        qualifications = list(static_router._capacity_registry._rows.values())
        observed_at = point.isoformat()
        for role in expanded_configuration["team_role_routes"]:
            template_route = role["primary"]
            candidate = json.loads(json.dumps(template_route))
            candidate["requested_model_id"] = "model.discovered." + role["role_id"]
            candidate["selection_evidence"] = {
                "source": "MODEL_DIRECTORY",
                "service_digest": route_service_digest(template_route),
                "listing_digest": "1" * 64,
                "observed_at": observed_at,
                "policy_digest": "2" * 64,
                "price_status": "UNKNOWN",
                "price_per_million_usd": None,
            }
            role["fallbacks"].append(candidate)
            candidate_config = LLMProviderConfig(
                provider_type="openai-compatible",
                base_url=candidate["endpoint_identity"],
                quick_model=candidate["requested_model_id"],
                deep_model=candidate["requested_model_id"],
                protocol=candidate["protocol"],
                deployment=candidate["deployment"],
                api_key_ref=candidate["credential_ref"],
                timeout=candidate["timeout_seconds"],
                max_retries=0,
                max_output_tokens=candidate["capacity"]["output_tokens"],
                max_input_bytes=candidate["capacity"]["max_input_bytes"],
                compatibility_profile="CONTROLLED_TEST",
            )
            opener = _Opener(content='{"discovered":true}')
            discovered_openers.append(opener)
            expanded_clients[digest(candidate)] = BudgetedModelClient(
                store=budget,
                grant_id=_GRANT_ID,
                provider_config=candidate_config,
                api_key=None,
                evidence=ModelServiceEvidence(
                    EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, candidate["provider_id"],
                ),
                request_worst_cost=Decimal("1"),
                max_output_tokens=candidate["capacity"]["output_tokens"],
                timeout_seconds=candidate["timeout_seconds"],
                max_response_bytes=candidate["capacity"]["max_response_bytes"],
                opener=opener,
                enforce_budget=True,
            )
            qualifications.append(CapacityQualification.for_bound_route(candidate, _counter))
        owner = ControlledCapacityOwner()
        expanded_factory = PaperTeamRunnerFactory(
            profile_dir=profile_dir,
            configuration=expanded_configuration,
            record_store=records,
            route_clients=expanded_clients,
            capacity_registry=TrustedCapacityRegistry(qualifications),
            clock=clock,
            clock_ready=lambda: True,
        )
        expanded_factory._model_fallback_factory_builder = build_discovered_factory
        expanded_factory._model_fallback_queue_target = base_factory
        return expanded_factory, owner

    base_factory._model_fallback_factory_builder = build_discovered_factory
    base_context = base_factory.prepare(
        first_task, evidence, tuple(first_task.evidence_refs),
        trusted_runtime_identity=identity,
        model_grant_identity=grant_identity,
    )
    assert discovery_requests == []
    assert callable(base_context.runner._role_router._on_configured_routes_exhausted)
    records.put_binding(dict(base_context.binding))
    first_request, _ = _create_request(
        base_context.binding, records, base_context.runner._role_router,
        role_id="market_analyst", request_id="scheduled-static-failure",
    )
    with pytest.raises(TeamRoleRouterError, match="ROLE_ATTEMPTS_EXHAUSTED"):
        base_context.runner._role_router.complete_role(
            "market_analyst", first_request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
        )

    assert discovery_requests == ["after-static-route-failure"], {
        "requests": [{
            "status": row["request"].get("status"),
            "preflight_error": row["request"].get("preflight_error"),
            "terminal": (row.get("result") or {}).get("status"),
            "attempts": [
                (item["start"]["route_index"], item.get("result", {}).get("status"),
                 item.get("result", {}).get("error_code"))
                for item in row["attempts"]
            ],
        } for row in records.list_requests(base_context.binding["run_id"])]
    }
    assert len(primary_failure.calls) == 1
    assert len(configured_failure.calls) == 1
    assert base_factory._has_pending_model_fallback()

    expanded_context = base_factory.prepare(
        second_task, evidence, tuple(second_task.evidence_refs),
        trusted_runtime_identity=identity,
        model_grant_identity=grant_identity,
    )
    market = next(row for row in expanded_context.binding["roles"] if row["role_id"] == "market_analyst")
    assert [route["requested_model_id"] for route in market["fallbacks"]] == [
        "model.fallback", "model.discovered.market_analyst",
    ]
    assert all(
        role["fallbacks"][-1]["requested_model_id"]
        == "model.discovered." + role["role_id"]
        for role in expanded_context.binding["roles"]
    )
    records.put_binding(dict(expanded_context.binding))
    request, preflight = _create_request(
        expanded_context.binding, records, expanded_context.runner._role_router,
        role_id="market_analyst", request_id="scheduled-discovered-market-analyst",
    )
    assert all(row["status"] == "QUALIFIED" for row in preflight["routes"])
    expanded_context.runner._role_router.complete_role(
        "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
    )
    journal = next(
        row for row in records.list_requests(expanded_context.binding["run_id"])
        if row["request"]["request_id"] == request["request_id"]
    )
    assert journal["result"]["status"] == "SUCCEEDED"
    assert journal["attempts"][-1]["start"]["route_index"] == 2
    assert sum(len(opener.calls) for opener in discovered_openers) == 1
    assert discovery_requests == ["after-static-route-failure"]
    assert expanded_context.cleanup_owner is not None
    expanded_context.cleanup_owner.revoke_all()
    assert expanded_context.cleanup_owner.revoked is True


def test_unqualified_fallback_is_excluded_after_durable_primary_failure(tmp_path, *, isolated_profile_lease_factory):
    template = _binding(fallback=True)
    primary_digest = digest(template["roles"][0]["primary"])
    fallback_digest = digest(template["roles"][0]["fallbacks"][0])
    primary = _FailingOpener()
    fallback = _Opener()
    binding, records, _budget, router, _clients, _openers = _make_router(
        tmp_path,
        fallback=True,
        opener_overrides={primary_digest: primary, fallback_digest: fallback},
        unqualified_route_digests={fallback_digest},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, preflight = _create_request(binding, records, router)
    assert [row["status"] for row in preflight["routes"]] == ["QUALIFIED", "REJECTED"]

    with pytest.raises(TeamRoleRouterError, match="ROLE_ATTEMPTS_EXHAUSTED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    journal = records.list_requests(binding["run_id"])[0]
    assert len(journal["attempts"]) == 1
    assert journal["attempts"][0]["result"]["status"] == "FAILED"
    assert len(primary.calls) == 1
    assert fallback.calls == []


def test_indeterminate_transport_loss_is_durable_before_fallback(tmp_path, *, isolated_profile_lease_factory):
    template = _binding(fallback=True)
    primary_digest = digest(template["roles"][0]["primary"])
    fallback_digest = digest(template["roles"][0]["fallbacks"][0])
    primary = _TimeoutOpener()
    fallback = _Opener(content="{\"fallback\":true}")
    binding, records, budget, router, _clients, _openers = _make_router(
        tmp_path,
        fallback=True,
        opener_overrides={primary_digest: primary, fallback_digest: fallback},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)

    completion = router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    journal = records.list_requests(binding["run_id"])[0]
    primary_attempt_id = journal["attempts"][0]["start"]["attempt_id"]
    assert journal["attempts"][0]["result"]["status"] == "INDETERMINATE"
    assert journal["attempts"][0]["result"]["error_code"] == "TIMEOUT"
    assert budget.reservation(_GRANT_ID, primary_attempt_id).status is ReservationStatus.INDETERMINATE
    assert completion.selected_attempt_id == journal["attempts"][1]["start"]["attempt_id"]
    assert len(primary.calls) == 1
    assert len(fallback.calls) == 1


def test_router_shared_service_semaphore_caps_concurrent_roles(tmp_path, *, isolated_profile_lease_factory):
    slow = _Opener(sleep_seconds=0.08)
    primary_digest = digest(_binding()["roles"][0]["primary"])
    binding, records, _budget, router, _clients, _openers = _make_router(
        tmp_path, opener_overrides={primary_digest: slow},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request_ids = []
    for role, request_id in (("market_analyst", "concurrent-market"), ("fundamental_analyst", "concurrent-fund")):
        request, _ = _create_request(binding, records, router, role_id=role, request_id=request_id)
        request_ids.append((role, request["request_id"]))

    errors = []

    def dispatch(role, request_id):
        try:
            router.complete_role(role, request_id, _MESSAGES, _RESPONSE_FORMAT)
        except BaseException as exc:  # captured for the main assertion
            errors.append(exc)

    threads = [threading.Thread(target=dispatch, args=item) for item in request_ids]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)

    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    assert len(slow.calls) == 2
    assert slow.max_active == 1


def test_queue_timeout_does_not_reserve_or_dispatch_waiting_request(tmp_path, *, isolated_profile_lease_factory):
    entered_provider = threading.Event()
    slow = _Opener(before_response=lambda _request: entered_provider.set(), sleep_seconds=0.3)
    market_digest = digest(_binding(timeout=10.0)["roles"][0]["primary"])
    fund_digest = digest(_binding(timeout=10.0, role_timeouts={"fundamental_analyst": 0.1})["roles"][1]["primary"])
    binding, records, budget, router, _clients, _openers = _make_router(
        tmp_path,
        opener_overrides={market_digest: slow, fund_digest: slow},
        timeout=10.0,
        role_timeouts={"fundamental_analyst": 0.1},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    first, _ = _create_request(binding, records, router, role_id="market_analyst", request_id="queue-first")
    second, _ = _create_request(binding, records, router, role_id="fundamental_analyst", request_id="queue-second")
    first_error = []

    def dispatch_first():
        try:
            router.complete_role("market_analyst", first["request_id"], _MESSAGES, _RESPONSE_FORMAT)
        except BaseException as exc:
            first_error.append(exc)

    thread = threading.Thread(target=dispatch_first)
    thread.start()
    if not entered_provider.wait(timeout=3):
        thread.join(timeout=1)
        assert entered_provider.is_set(), f"provider was not reached; dispatch error: {first_error!r}"
    with pytest.raises(TeamRoleRouterError, match="ROLE_ROUTE_CONCURRENCY_TIMEOUT"):
        router.complete_role("fundamental_analyst", second["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    thread.join(timeout=3)

    assert not thread.is_alive()
    assert first_error == []
    entries = {row["request"]["request_id"]: row for row in records.list_requests(binding["run_id"])}
    assert len(entries[first["request_id"]]["attempts"]) == 1
    assert entries[second["request_id"]]["attempts"] == ()
    assert budget.state(_GRANT_ID).used_calls == 1


def test_trusted_expiry_during_reserve_seals_attempt_and_never_uses_fallback(tmp_path, *, isolated_profile_lease_factory):
    binding_template = _binding(fallback=True)
    primary_digest = digest(binding_template["roles"][0]["primary"])
    fallback_digest = digest(binding_template["roles"][0]["fallbacks"][0])
    clock_state = {"reading": ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK")}

    def clock():
        return clock_state["reading"]

    binding, records, budget, router, clients, openers = _make_router(
        tmp_path, fallback=True, clock_function=clock,
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    original_reserve = budget.reserve
    mark_calls = []
    original_mark = budget.mark_dispatched

    def reserve_then_expire(*args, **kwargs):
        reservation = original_reserve(*args, **kwargs)
        expiry = datetime.fromisoformat(binding["expires_at"])
        clock_state["reading"] = ClockReading(expiry, expiry, "CONTROLLED_TEST_CLOCK")
        return reservation

    def observe_mark(*args, **kwargs):
        mark_calls.append(args)
        return original_mark(*args, **kwargs)

    budget.reserve = reserve_then_expire
    budget.mark_dispatched = observe_mark

    with pytest.raises(TeamRoleRouterError, match="TEAM_BINDING_EXPIRED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    entry = records.list_requests(binding["run_id"])[0]
    attempt = entry["attempts"][0]
    reservation = clients[primary_digest].reservation(attempt["start"]["attempt_id"])
    assert attempt["result"]["status"] == "FAILED"
    assert attempt["result"]["error_code"] == "TEAM_BINDING_EXPIRED"
    assert entry["result"]["status"] == "FAILED"
    assert reservation.status is ReservationStatus.FAILED
    assert reservation.reserved_cost == Decimal("1")
    assert mark_calls == []
    assert openers[primary_digest].calls == []
    assert openers[fallback_digest].calls == []
    assert budget.state(_GRANT_ID).used_calls == 1


def test_trusted_expiry_during_mark_is_known_unsent_and_never_uses_fallback(tmp_path, *, isolated_profile_lease_factory):
    binding_template = _binding(fallback=True)
    primary_digest = digest(binding_template["roles"][0]["primary"])
    fallback_digest = digest(binding_template["roles"][0]["fallbacks"][0])
    clock_state = {"reading": ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK")}

    def clock():
        return clock_state["reading"]

    binding, records, budget, router, clients, openers = _make_router(
        tmp_path, fallback=True, clock_function=clock,
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    original_mark = budget.mark_dispatched

    def mark_then_expire(*args, **kwargs):
        reservation = original_mark(*args, **kwargs)
        expiry = datetime.fromisoformat(binding["expires_at"])
        clock_state["reading"] = ClockReading(expiry, expiry, "CONTROLLED_TEST_CLOCK")
        return reservation

    budget.mark_dispatched = mark_then_expire

    with pytest.raises(TeamRoleRouterError, match="TEAM_BINDING_EXPIRED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    entry = records.list_requests(binding["run_id"])[0]
    attempt = entry["attempts"][0]
    reservation = clients[primary_digest].reservation(attempt["start"]["attempt_id"])
    assert attempt["result"]["status"] == "FAILED"
    assert attempt["result"]["error_code"] == "TEAM_BINDING_EXPIRED"
    assert entry["result"]["status"] == "FAILED"
    assert reservation.status is ReservationStatus.FAILED
    assert reservation.reserved_cost == Decimal("1")
    assert openers[primary_digest].calls == []
    assert openers[fallback_digest].calls == []
    assert budget.state(_GRANT_ID).used_calls == 1


def test_parsed_response_is_late_archived_when_budget_is_sealed_before_team_result(tmp_path, *, isolated_profile_lease_factory):
    holder = {}
    route_digest = digest(_binding(fallback=True)["roles"][0]["primary"])
    fallback_digest = digest(_binding(fallback=True)["roles"][0]["fallbacks"][0])
    fallback = _Opener(content="{\"must_not\":\"dispatch\"}")

    def seal_budget_only(_wire_request):
        binding = holder["binding"]
        records = holder["records"]
        budget = holder["budget"]
        request = holder["request"]
        start = records.list_requests(binding["run_id"])[0]["attempts"][0]["start"]
        budget.finish_failure(_GRANT_ID, start["attempt_id"], "RESULT_UNKNOWN", indeterminate=True)

    primary = _Opener(before_response=seal_budget_only, content="{\"valid\":\"late\"}")
    binding, records, budget, router, _clients, _openers = _make_router(
        tmp_path,
        fallback=True,
        opener_overrides={route_digest: primary, fallback_digest: fallback},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    holder.update(binding=binding, records=records, budget=budget, request=request)

    with pytest.raises(TeamRoleRouterError, match="LATE_RESPONSE_UNSELECTED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    journal = records.list_requests(binding["run_id"])[0]
    late_rows = records.list_late_responses(binding["run_id"])
    assert journal["attempts"][0]["result"]["status"] == "INDETERMINATE"
    assert journal["attempts"][0]["result"]["error_code"] == "RESULT_UNKNOWN"
    assert journal["result"] is None
    assert late_rows[0]["reason"] == "ATTEMPT_TERMINAL_SEALED"
    assert late_rows[0]["response_content"] == "{\"valid\":\"late\"}"
    assert len(primary.calls) == 1
    assert fallback.calls == []
    assert budget.state(_GRANT_ID).used_calls == 1


def test_late_primary_response_is_archived_after_fallback_selection(tmp_path, *, isolated_profile_lease_factory):
    holder = {}
    primary_route = _binding(fallback=True)["roles"][0]["primary"]
    fallback_route = _binding(fallback=True)["roles"][0]["fallbacks"][0]
    primary_digest = digest(primary_route)
    fallback_digest = digest(fallback_route)
    fallback = _Opener(content="{\"selected\":\"fallback\"}")
    interleaved = {"done": False}

    def seal_then_select_fallback(_wire_request):
        if interleaved["done"]:
            return
        interleaved["done"] = True
        binding = holder["binding"]
        records = holder["records"]
        budget = holder["budget"]
        router = holder["router"]
        request = holder["request"]
        journal = records.list_requests(binding["run_id"])[0]
        start = journal["attempts"][0]["start"]
        attempt_id = start["attempt_id"]
        budget.finish_failure(_GRANT_ID, attempt_id, "RESULT_UNKNOWN", indeterminate=True)
        records.put_attempt_result({
            "record_schema": "AQN-TEAM-ROLE-ATTEMPT-RESULT/1",
            "attempt_id": attempt_id,
            "request_id": request["request_id"],
            "run_id": binding["run_id"],
            "task_id": binding["task_id"],
            "binding_hash": binding["binding_hash"],
            "role_id": "market_analyst",
            "route_index": 0,
            "route_digest": start["route_digest"],
            "status": "INDETERMINATE",
            "fallback_reason": None,
            "response_reported_model": None,
            "response_model_source": "UNKNOWN",
            "response_model_verified": False,
            "input_tokens": None,
            "output_tokens": 0,
            "reserved_cost": "1",
            "response_content": None,
            "response_digest": None,
            "error_code": "RESULT_UNKNOWN",
            "completed_at": "2026-10-04T10:30:01+08:00",
        })
        nested = router.complete_role(
            "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
        )
        assert nested.selected_attempt_id.endswith(f":1:{fallback_digest[:16]}")

    primary = _Opener(before_response=seal_then_select_fallback, content="{\"late\":true}")
    binding, records, budget, router, _clients, _openers = _make_router(
        tmp_path,
        fallback=True,
        opener_overrides={primary_digest: primary, fallback_digest: fallback},
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    request, _ = _create_request(binding, records, router)
    holder.update(binding=binding, records=records, budget=budget, router=router, request=request)

    completion = router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    journal = records.list_requests(binding["run_id"])[0]
    late_rows = records.list_late_responses(binding["run_id"])

    assert completion.selected_attempt_id == journal["result"]["selected_attempt_id"]
    assert completion.selected_attempt_id.endswith(f":1:{fallback_digest[:16]}")
    assert journal["attempts"][0]["result"]["status"] == "INDETERMINATE"
    assert journal["attempts"][1]["result"]["status"] == "SUCCEEDED"
    assert len(late_rows) == 1
    assert late_rows[0]["reason"] == "TERMINAL_SELECTION_CLOSED"
    assert late_rows[0]["response_content"] == "{\"late\":true}"
    assert budget.reservation(_GRANT_ID, journal["attempts"][0]["start"]["attempt_id"]).status is ReservationStatus.INDETERMINATE
    assert len(primary.calls) == 1
    assert len(fallback.calls) == 1
