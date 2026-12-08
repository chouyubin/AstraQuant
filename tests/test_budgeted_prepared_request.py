from __future__ import annotations

from dataclasses import asdict
from decimal import Decimal
import hashlib
import json
import time

import pytest

from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    BudgetedProviderError,
    ConsumptionPolicy,
    EvidenceOrigin,
    ModelCompletion,
    ModelLocation,
    ModelServiceEvidence,
    PreDispatchGuardRejected,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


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
    def __init__(self, payload: dict):
        self.payload = payload
        self.calls = []

    def __call__(self, request, *, timeout):
        self.calls.append((request, timeout))
        return _Response(self.payload, request.full_url)


def _grant():
    return BudgetGrant(
        "model@1", 1, "account", BudgetKind.MODEL, "TEST_UNITS",
        Decimal("5"), Decimal("1"), 20, 4096, 32_000, ConsumptionPolicy.LIMITED,
    )


def _client(tmp_path, opener, *, protocol="openai-chat-completions", model="controlled-model",
            base_url="http://127.0.0.1:9999/v1", reasoning_effort=None, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "model-budget.sqlite3", parent=True))
    store.register_grant(_grant())
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url=base_url,
        quick_model=model, deep_model=model, protocol=protocol,
        deployment="USER_CONFIGURED_LOCAL", reasoning_effort=reasoning_effort,
        max_output_tokens=1024, max_input_bytes=32_000,
    )
    client = BudgetedModelClient(
        store=store, grant_id="model@1", provider_config=config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "SOURCE_FAKE"),
        request_worst_cost="1", max_output_tokens=1024, timeout_seconds=8,
        max_response_bytes=4096, opener=opener,
    )
    return store, client


def test_usage_grant_recheck_reads_one_verified_snapshot_and_sees_next_revocation(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    opener = _Opener({})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    connect = store._connect
    verify = store._verify_integrity
    reads = []
    verified = []

    def track_connect(**kwargs):
        connection = connect(**kwargs)
        reads.append(connection)
        return connection

    def track_integrity(connection, grant_id):
        assert connection.in_transaction
        verified.append(connection)
        return verify(connection, grant_id)

    monkeypatch.setattr(store, "_connect", track_connect)
    monkeypatch.setattr(store, "_verify_integrity", track_integrity)
    client.assert_usage_grant_active()
    assert len(reads) == 1 and reads == verified

    with monkeypatch.context() as stale:
        stale.setattr(client, "_effective_policy_hash", "0" * 64)
        with pytest.raises(BudgetedProviderError, match="effective usage policy changed") as error:
            client.assert_usage_grant_active()
        assert error.value.code == "BUDGET_POLICY_STALE"

    store.revoke_grant(_grant().grant_id)
    reads.clear()
    verified.clear()
    with monkeypatch.context() as malformed:
        malformed.setattr(client, "_effective_policy_hash", "invalid")
        with pytest.raises(BudgetedProviderError) as revoked:
            client.assert_usage_grant_active()
        assert revoked.value.code == "GRANT_REVOKED"
        assert len(reads) == 1 and reads == verified
        malformed.setattr(client, "_grant_account_id", "different-account")
        with pytest.raises(BudgetedProviderError) as mismatch:
            client.assert_usage_grant_active()
        assert mismatch.value.code == "GRANT_BINDING_MISMATCH"
    assert opener.calls == []


def _preserved_legacy_identity_hash(client, outgoing):
    grant_id, grant_version, _account_id, _kind = client.usage_grant_identity
    identity = {
        "endpoint": client._endpoint,
        "evidence_origin": client.evidence_origin.value,
        "model_location": client.model_location.value,
        "provider_id": client.provider_id,
        "grant_id": grant_id,
        "grant_version": grant_version,
        "grant_config_hash": client._grant_config_hash,
        "effective_policy_hash": client._effective_policy_hash,
        "effective_policy_owner": client._effective_policy_owner,
        "worst_case_cost": None if client._request_worst_cost is None else str(client._request_worst_cost),
        "max_input_bytes": client.max_input_bytes,
        "input_bytes": len(json.dumps(
            outgoing, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")),
        "max_output_tokens": client._max_output_tokens,
        "max_response_bytes": client.max_response_bytes,
        "local_process_binding_id": client._local_binding_id,
        "payload": outgoing,
    }
    raw = json.dumps(identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def test_prepared_body_is_pure_exact_and_metadata_is_separate(tmp_path, *, isolated_profile_lease_factory):
    opener = _Opener({
        "choices": [{"message": {"content": "受控结果"}}],
        "usage": {"prompt_tokens": 17, "completion_tokens": 3},
        "model": "backend-reported-model",
    })
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [
        {"role": "system", "content": "保留完整证据"},
        {"role": "user", "content": "分析星河🙂"},
    ]
    schema = {"type": "json_schema", "json_schema": {"name": "decision", "strict": True,
                                                        "schema": {"type": "object", "required": ["result"]}}}

    prepared = client.prepare_request(messages, response_format=schema)
    assert opener.calls == []
    assert store.state("model@1").used_calls == 0
    assert hashlib.sha256(prepared.wire_bytes).hexdigest() == prepared.body_digest
    assert prepared.model_id == "controlled-model"
    assert prepared.protocol == "openai-chat-completions"
    assert (prepared.max_input_bytes, prepared.max_output_tokens, prepared.max_response_bytes) == (32_000, 1024, 4096)
    body = json.loads(prepared.wire_bytes)
    assert body["messages"] == messages
    assert body["response_format"] == schema
    assert "星河🙂" in prepared.wire_bytes.decode("utf-8")

    envelope = client.complete_with_metadata(
        "attempt-1", messages, response_format=schema, expected_body_digest=prepared.body_digest,
    )
    assert len(opener.calls) == 1
    request, timeout = opener.calls[0]
    assert request.data == prepared.wire_bytes
    assert 0 < timeout <= 8
    assert timeout > 7
    assert store.reservation("model@1", "attempt-1").payload_hash == prepared.budget_request_identity_hash
    assert envelope.receipt.request_id == "attempt-1"
    assert envelope.receipt.content == "受控结果"
    assert envelope.response_reported_model == "backend-reported-model"
    assert envelope.response_model_source == "PROVIDER_RESPONSE_FIELD"
    assert envelope.response_model_verified is False
    assert envelope.input_tokens == 17
    assert envelope.response_bytes == len(_Response(opener.payload, request.full_url).raw)
    assert envelope.body_digest == prepared.body_digest
    assert tuple(asdict(envelope.receipt)) == (
        "request_id", "content", "output_tokens", "reserved_cost", "evidence_origin",
        "model_location", "provider_id", "model", "cached",
    )


def test_digest_mismatch_and_empty_timeout_budget_never_reserve_or_send(tmp_path, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "x"}}], "usage": {"completion_tokens": 1}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "bound input"}]
    prepared = client.prepare_request(messages)

    with pytest.raises(BudgetedProviderError) as mismatch:
        client.complete_with_metadata(
            "bad-digest", messages, expected_body_digest="0" * 64,
        )
    assert mismatch.value.code == "PREPARED_BODY_DIGEST_MISMATCH"
    with pytest.raises(BudgetedProviderError) as exhausted:
        client.complete_with_metadata(
            "no-time", messages, expected_body_digest=prepared.body_digest,
            timeout_budget_seconds=0,
        )
    assert exhausted.value.code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert opener.calls == []
    assert store.state("model@1").used_calls == 0


def test_metadata_deadline_covers_prepare_and_slow_reserve(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "x"}}], "usage": {"completion_tokens": 1}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "slow reserve"}]
    prepared = client.prepare_request(messages)
    original_reserve = store.reserve
    mark_calls = []

    def slow_reserve(*args, **kwargs):
        result = original_reserve(*args, **kwargs)
        time.sleep(0.12)
        return result

    original_mark = store.mark_dispatched

    def observe_mark(*args, **kwargs):
        mark_calls.append(args)
        return original_mark(*args, **kwargs)

    monkeypatch.setattr(store, "reserve", slow_reserve)
    monkeypatch.setattr(store, "mark_dispatched", observe_mark)
    with pytest.raises(BudgetedProviderError) as exhausted:
        client.complete_with_metadata(
            "reserve-deadline", messages, expected_body_digest=prepared.body_digest,
            timeout_budget_seconds=0.05,
        )

    reservation = store.reservation("model@1", "reserve-deadline")
    assert exhausted.value.code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert reservation.status.value == "FAILED"
    assert reservation.error_code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert mark_calls == []
    assert opener.calls == []
    assert store.state("model@1").used_calls == 1


def test_metadata_deadline_includes_internal_prepare_before_reservation(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "x"}}], "usage": {"completion_tokens": 1}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "slow prepare"}]
    prepared = client.prepare_request(messages)
    original_prepare = client._prepare_request

    def slow_prepare(*args, **kwargs):
        time.sleep(0.12)
        return original_prepare(*args, **kwargs)

    monkeypatch.setattr(client, "_prepare_request", slow_prepare)
    with pytest.raises(BudgetedProviderError) as exhausted:
        client.complete_with_metadata(
            "prepare-deadline", messages,
            expected_body_digest=prepared.body_digest, timeout_budget_seconds=0.05,
        )

    assert exhausted.value.code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert store.state("model@1").used_calls == 0
    with pytest.raises(BudgetedProviderError) as missing:
        store.reservation("model@1", "prepare-deadline")
    assert missing.value.code == "RESERVATION_NOT_FOUND"
    assert opener.calls == []


def test_metadata_deadline_covers_slow_mark_but_legacy_timeout_starts_after_mark(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "x"}}], "usage": {"completion_tokens": 1}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "slow mark"}]
    prepared = client.prepare_request(messages)
    original_mark = store.mark_dispatched

    def slow_mark(*args, **kwargs):
        result = original_mark(*args, **kwargs)
        time.sleep(0.12)
        return result

    monkeypatch.setattr(store, "mark_dispatched", slow_mark)
    with pytest.raises(BudgetedProviderError) as exhausted:
        client.complete_with_metadata(
            "mark-deadline", messages, expected_body_digest=prepared.body_digest,
            timeout_budget_seconds=0.05,
        )

    reservation = store.reservation("model@1", "mark-deadline")
    assert exhausted.value.code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert reservation.status.value == "FAILED"
    assert reservation.error_code == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert reservation.reserved_cost == Decimal("1")
    assert opener.calls == []

    # The legacy API's timeout remains transport-local: time spent in reserve
    # does not consume its historical post-dispatch timeout window.
    legacy_store, legacy_client = _client(tmp_path / "legacy", opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    original_legacy_reserve = legacy_store.reserve

    def slow_legacy_reserve(*args, **kwargs):
        result = original_legacy_reserve(*args, **kwargs)
        time.sleep(0.12)
        return result

    monkeypatch.setattr(legacy_store, "reserve", slow_legacy_reserve)
    receipt = legacy_client.complete("legacy-after-slow-reserve", messages)
    assert receipt.content == "x"
    assert opener.calls[-1][1] == 8
    assert legacy_store.reservation("model@1", "legacy-after-slow-reserve").status.value == "SUCCEEDED"


@pytest.mark.parametrize(
    "guard,expected_code",
    [
        (lambda: (_ for _ in ()).throw(RuntimeError("do not expose this text")), "PREDISPATCH_GUARD_REJECTED"),
        (lambda: "not a stable refusal code", "PREDISPATCH_GUARD_REJECTED"),
        (lambda: "TEAM_BINDING_EXPIRED", "TEAM_BINDING_EXPIRED"),
    ],
)
def test_metadata_guard_rejection_before_reservation_is_safe(tmp_path, guard, expected_code, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "x"}}], "usage": {"completion_tokens": 1}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "guarded"}]
    prepared = client.prepare_request(messages)

    with pytest.raises(BudgetedProviderError) as rejected:
        client.complete_with_metadata(
            "guard-rejected", messages, expected_body_digest=prepared.body_digest,
            pre_dispatch_guard=guard,
        )

    assert isinstance(rejected.value, PreDispatchGuardRejected)
    assert rejected.value.code == expected_code
    assert "do not expose" not in str(rejected.value)
    assert store.state("model@1").used_calls == 0
    with pytest.raises(BudgetedProviderError, match="RESERVATION_NOT_FOUND"):
        store.reservation("model@1", "guard-rejected")
    assert opener.calls == []


def test_non_callable_metadata_guard_rejects_before_reservation_or_send(tmp_path, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "x"}}], "usage": {"completion_tokens": 1}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "guard argument"}]
    prepared = client.prepare_request(messages)

    with pytest.raises(PreDispatchGuardRejected) as rejected:
        client.complete_with_metadata(
            "invalid-guard", messages, expected_body_digest=prepared.body_digest,
            pre_dispatch_guard=object(),
        )

    assert rejected.value.code == "PREDISPATCH_GUARD_REJECTED"
    assert store.state("model@1").used_calls == 0
    assert opener.calls == []


def test_cached_metadata_is_unknown_and_does_not_claim_response_bytes(tmp_path, *, isolated_profile_lease_factory):
    opener = _Opener({
        "choices": [{"message": {"content": "durable answer"}}],
        "usage": {"prompt_tokens": 8, "completion_tokens": 2},
        "model": "first-call-backend",
    })
    _store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    messages = [{"role": "user", "content": "same input"}]
    prepared = client.prepare_request(messages)
    first = client.complete_with_metadata(
        "same-attempt", messages, expected_body_digest=prepared.body_digest,
    )
    replay = client.complete_with_metadata(
        "same-attempt", messages, expected_body_digest=prepared.body_digest,
    )

    assert first.receipt.cached is False
    assert replay.receipt.cached is True
    assert replay.receipt.content == first.receipt.content
    assert replay.response_reported_model is None
    assert replay.response_model_source == "UNKNOWN"
    assert replay.response_model_verified is False
    assert replay.input_tokens is None
    assert replay.response_bytes is None
    assert replay.body_digest == prepared.body_digest
    assert len(opener.calls) == 1


def test_shared_builder_includes_mimo_automatic_option_and_responses_translation(tmp_path, *, isolated_profile_lease_factory):
    chat_opener = _Opener({
        "choices": [{"message": {"content": "{}"}}], "usage": {"completion_tokens": 2},
    })
    chat_store, chat = _client(
        tmp_path / "chat", chat_opener, model="mimo-v2.5", base_url="https://api.xiaomimimo.com/v1",
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    prepared_chat = chat.prepare_request([{"role": "user", "content": "输出JSON"}])
    assert json.loads(prepared_chat.wire_bytes)["thinking"] == {"type": "disabled"}
    chat._endpoint = "https://api.xiaomimimo.com/v1/chat/completions"
    # Rebuild after the controlled endpoint substitution used by this fake-only fixture.
    prepared_chat = chat.prepare_request([{"role": "user", "content": "输出JSON"}])
    chat.complete_with_metadata(
        "mimo-attempt", [{"role": "user", "content": "输出JSON"}],
        expected_body_digest=prepared_chat.body_digest,
    )
    assert json.loads(chat_opener.calls[0][0].data)["thinking"] == {"type": "disabled"}
    legacy_chat_messages = [{"role": "user", "content": "旧路径🙂"}]
    chat.complete("mimo-legacy", legacy_chat_messages)
    legacy_chat_body = {
        "model": "mimo-v2.5",
        "messages": legacy_chat_messages,
        "max_tokens": 1024,
        "thinking": {"type": "disabled"},
    }
    expected_legacy_chat_bytes = json.dumps(
        legacy_chat_body, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    assert chat_opener.calls[1][0].data == expected_legacy_chat_bytes
    assert chat_store.reservation("model@1", "mimo-legacy").payload_hash == _preserved_legacy_identity_hash(
        chat, legacy_chat_body,
    )

    response_opener = _Opener({
        "output_text": "结构化结果", "usage": {"input_tokens": 11, "output_tokens": 4},
    })
    response_store, responses = _client(
        tmp_path / "responses", response_opener, protocol="openai-responses", reasoning_effort="high",
    isolated_profile_lease_factory=isolated_profile_lease_factory)
    schema = {
        "type": "json_schema",
        "json_schema": {"name": "answer", "schema": {"type": "object"}, "strict": True},
    }
    request_messages = [{"role": "user", "content": "研究🙂"}]
    prepared_responses = responses.prepare_request(request_messages, response_format=schema)
    body = json.loads(prepared_responses.wire_bytes)
    assert body["input"] == request_messages
    assert body["reasoning"] == {"effort": "high"}
    assert body["text"] == {
        "format": {"type": "json_schema", "name": "answer", "schema": {"type": "object"}, "strict": True},
    }
    envelope = responses.complete_with_metadata(
        "responses-attempt", request_messages, response_format=schema,
        expected_body_digest=prepared_responses.body_digest, timeout_budget_seconds=1.25,
    )
    assert 0 < response_opener.calls[0][1] <= 1.25
    assert response_opener.calls[0][1] > 1.0
    assert envelope.input_tokens == 11
    assert envelope.response_reported_model is None
    assert envelope.response_model_source == "UNKNOWN"

    # Legacy complete keeps the original Chat-shaped wrapper on the same
    # Responses transport; only the new @2 seam translates it to direct form.
    legacy = responses.complete("responses-legacy", request_messages, response_format=schema)
    assert legacy.content == "结构化结果"
    legacy_response_body = {
        "model": "controlled-model",
        "input": request_messages,
        "max_output_tokens": 1024,
        "reasoning": {"effort": "high"},
        "text": {"format": schema},
    }
    expected_legacy_response_bytes = json.dumps(
        legacy_response_body, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    assert response_opener.calls[1][0].data == expected_legacy_response_bytes
    assert response_store.reservation("model@1", "responses-legacy").payload_hash == _preserved_legacy_identity_hash(
        responses, legacy_response_body,
    )

    unsupported = {"type": "json_schema", "json_schema": {"name": "answer", "schema": {}}}
    with pytest.raises(BudgetedProviderError) as invalid:
        responses.prepare_request(request_messages, response_format=unsupported)
    assert invalid.value.code == "RESPONSE_FORMAT_CONVERSION_UNSUPPORTED"
    assert len(response_opener.calls) == 2


def test_legacy_completion_shape_and_asdict_remain_unchanged(tmp_path, *, isolated_profile_lease_factory):
    opener = _Opener({"choices": [{"message": {"content": "legacy"}}], "usage": {"completion_tokens": 1}})
    _store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    result = client.complete("legacy-id", [{"role": "user", "content": "preserve"}])
    assert isinstance(result, ModelCompletion)
    assert result.request_id == "legacy-id"
    assert set(asdict(result)) == {
        "request_id", "content", "output_tokens", "reserved_cost", "evidence_origin",
        "model_location", "provider_id", "model", "cached",
    }
