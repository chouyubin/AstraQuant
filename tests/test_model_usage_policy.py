"""Product model usage stays durable after cumulative budget removal."""
from dataclasses import asdict
from decimal import Decimal
import io
import json
from pathlib import Path
from tempfile import mkdtemp
from urllib.error import HTTPError

import pytest
from hypothesis import given, settings, strategies as st

from aq_next.providers.budgeted import (
    BudgetKind, BudgetStore, BudgetedModelClient, BudgetedProviderError,
    EvidenceOrigin, ModelLocation, ModelServiceEvidence, ReservationStatus,
    _MODEL_USAGE_POLICY_OWNER_ID,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.settings import LLMSettingsStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench
from test_budgeted_provider import RecordingOpener, _config, _grant, _messages


def _save_usage_settings(profile, *, isolated_profile_lease_factory):
    LLMSettingsStore(profile, profile_lease=isolated_profile_lease_factory(profile)).save({
        "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_LOCAL",
        "base_url": "http://127.0.0.1:9999/v1", "quick_model": "local-test-model",
        "deep_model": "deep-test-model", "enabled": True, "max_output_tokens": 16,
        "api_key": "controlled-fixture-key",
    })


def _usage_client(store, opener, *, cost="1"):
    source_config = _five_role_usage_source_config()
    grant = store.grant("model-main-v1")
    if grant.currency != "USER_MODEL_CALL_UNITS":
        raise AssertionError("usage-only fixtures require a USER_MODEL_CALL_UNITS grant")
    policy = store.effective_policy(grant.grant_id)
    if (
        policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
        or policy.source_config_hash != BudgetStore.source_config_hash(source_config)
        or policy.max_input_bytes != 64_000
        or policy.max_output_tokens != 16
    ):
        store.ensure_model_usage_grant(
            grant.grant_id, grant.grant_version, grant.account_id,
            source_config=source_config, max_output_tokens=16, max_input_bytes=64_000,
        )
    return BudgetedModelClient(
        store=store, grant_id="model-main-v1", provider_config=_config(), api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "TEST_USAGE"),
        request_worst_cost=cost, max_output_tokens=16, opener=opener, enforce_budget=False,
        usage_policy_source_config=source_config,
    )


def _five_role_usage_source_config():
    """A complete controlled route set for owner-issued MODEL policy tests."""
    route = {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "a" * 64,
        "endpoint_identity": "http://127.0.0.1:9999/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_LOCAL",
        "credential_ref": "controlled-fixture-key-ref",
        "requested_model_id": "local-test-model",
        "request_options": {},
        "capacity": {"output_tokens": 16, "max_input_bytes": 64_000},
        "timeout_seconds": 5.0,
        "concurrency_limit": 1,
    }
    return {"team_role_routes": [
        {"role_id": role_id, "primary": dict(route), "fallbacks": []}
        for role_id in (
            "market_analyst", "fundamental_analyst", "news_announcement_analyst",
            "counter_reviewer", "synthesizer",
        )
    ]}


@given(keys=st.lists(st.integers(min_value=0, max_value=7), min_size=1, max_size=12))
@settings(max_examples=16, deadline=None, database=None, derandomize=True)
def test_usage_only_records_unique_calls_past_old_limits_and_survives_reopen(keys):
    # One fixture per generated example; no shared pytest fixture or account.
    import os
    root = Path(mkdtemp(prefix="model-usage-", dir=os.environ["TEMP"]))
    with ProfileLease.acquire(root) as lease:
        store = BudgetStore(root / "usage.sqlite3", profile_lease=lease)
        original = _grant(total="1", per_request="1", calls=1, currency="USER_MODEL_CALL_UNITS")
        store.register_grant(original)
        opener = RecordingOpener()
        client = _usage_client(store, opener, cost="2")
        request_ids = ["first", "second"] + [f"request-{key}" for key in keys]
        for request_id in request_ids:
            client.complete(request_id, _messages())
        count = len(set(request_ids))
        assert opener.calls == count
        assert store.state(original.grant_id).used_calls == count
        assert store.state(original.grant_id).reserved_cost == Decimal("0")
        assert all(
            store.reservation(original.grant_id, request_id).reserved_cost is None
            for request_id in set(request_ids)
        )
        assert store.grant(original.grant_id).canonical() == original.canonical()
        status = client.budget_status()
        assert status["status"] == "TRACKING"
        assert status["remaining_calls"] is status["remaining_units"] is status["available_request_count"] is None

        reopened = BudgetStore(root / "usage.sqlite3", profile_lease=lease)
        next_opener = RecordingOpener()
        next_client = _usage_client(reopened, next_opener, cost="2")
        assert next_client.complete("first", _messages()).cached is True
        assert next_opener.calls == 0
        next_client.complete("after-reopen", _messages())
        assert next_opener.calls == 1
        assert reopened.state(original.grant_id).used_calls == count + 1


def test_legacy_model_grant_reused_without_changing_identity_or_history(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    old = _grant(total="4", per_request="2", calls=2, currency="USER_MODEL_CALL_UNITS")
    store.register_grant(old)
    store.reserve(old.grant_id, "old-request", "old-hash", "2", 16)
    source_config = _five_role_usage_source_config()
    actual = store.ensure_model_usage_grant(
        old.grant_id, 1, old.account_id, source_config=source_config,
        max_output_tokens=16, max_input_bytes=64_000,
    )
    assert actual.canonical() == old.canonical()
    assert store.reservation(old.grant_id, "old-request").payload_hash == "old-hash"
    assert store.state(old.grant_id).used_calls == 1
    with pytest.raises(BudgetedProviderError, match="GRANT_CONFLICT"):
        store.ensure_model_usage_grant(
            old.grant_id, 1, "another-account", source_config=source_config,
            max_output_tokens=16, max_input_bytes=64_000,
        )


def test_data_limits_cannot_be_disabled_by_model_usage_policy(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    store.register_grant(_grant(kind=BudgetKind.DATA, total="1", calls=1))
    with pytest.raises(BudgetedProviderError, match="BUDGET_KIND_MISMATCH"):
        store.reserve("model-main-v1", "bypass", "hash", "1", 16, enforce_budget=False)
    assert store.state("model-main-v1").used_calls == 0
    store.reserve("model-main-v1", "first", "hash-1", "1", 16)
    with pytest.raises(BudgetedProviderError, match="CALL_LIMIT_EXHAUSTED"):
        store.reserve("model-main-v1", "second", "hash-2", "1", 16)


def test_usage_only_preserves_capacity_revocation_and_idempotency(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    store.register_grant(_grant(total="1", calls=1, currency="USER_MODEL_CALL_UNITS"))
    opener = RecordingOpener()
    client = _usage_client(store, opener)
    policy_hash = store.effective_policy("model-main-v1").event_hash
    client.complete("same", _messages())
    with pytest.raises(BudgetedProviderError, match="IDEMPOTENCY_CONFLICT"):
        client.complete("same", [{"role": "user", "content": "different"}])
    with pytest.raises(BudgetedProviderError, match="OUTPUT_TOKEN_LIMIT"):
        store.reserve(
            "model-main-v1", "too-many-output", "hash", "1", 17,
            enforce_budget=False, input_bytes=1, expected_policy_hash=policy_hash,
        )
    with pytest.raises(BudgetedProviderError, match="INPUT_BYTES_LIMIT"):
        client.complete("too-much-input", [{"role": "user", "content": "x" * 64_000}])
    assert opener.calls == 1
    store.revoke_grant("model-main-v1")
    with pytest.raises(BudgetedProviderError, match="GRANT_REVOKED"):
        client.complete("after-revoke", _messages())
    assert client.budget_status()["status"] == "REVOKED"
    assert opener.calls == 1


def test_rate_limit_and_unknown_results_remain_recorded_without_blind_retry(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    store.register_grant(_grant(total="1", calls=1, currency="USER_MODEL_CALL_UNITS"))
    limited = RecordingOpener(failure=HTTPError("http://127.0.0.1:9999/v1/chat/completions", 429,
                                              "limited", {}, io.BytesIO(b"limited")))
    client = _usage_client(store, limited)
    with pytest.raises(BudgetedProviderError, match="HTTP_ERROR"):
        client.complete("rate-limited", _messages())
    with pytest.raises(BudgetedProviderError, match="HTTP_ERROR"):
        client.complete("rate-limited", _messages())
    assert limited.calls == 1
    assert store.reservation("model-main-v1", "rate-limited").status is ReservationStatus.FAILED
    timeout = RecordingOpener(failure=TimeoutError("controlled timeout"))
    uncertain = _usage_client(store, timeout)
    with pytest.raises(BudgetedProviderError, match="TIMEOUT"):
        uncertain.complete("unknown", _messages())
    with pytest.raises(BudgetedProviderError, match="TIMEOUT"):
        uncertain.complete("unknown", _messages())
    assert timeout.calls == 1
    assert store.reservation("model-main-v1", "unknown").status is ReservationStatus.INDETERMINATE
    assert client.budget_status()["used_calls"] == 2


def test_old_settings_budget_fields_are_retired_on_read_and_save(tmp_path, *, isolated_profile_lease_factory):
    store = LLMSettingsStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    legacy = asdict(LLMProviderConfig()) | {"budget_max_calls": 1, "budget_total_units": "1", "budget_max_request_units": "1"}
    store.secret_store.save(json.dumps({"schema": "AQN-CONNECTION/1", "config": legacy, "api_key": ""}))
    retired = {"budget_max_calls", "budget_total_units", "budget_max_request_units"}
    assert retired.isdisjoint(store.public_config())
    store.save({"display_name": "usage only"})
    assert retired.isdisjoint(json.loads(store.settings_path.read_text(encoding="utf-8")))
    assert retired.isdisjoint(json.loads(store.secret_store.read())["config"])
    bench = Workbench(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    with pytest.raises(ValueError, match="MODEL_BUDGET_SETTINGS_REMOVED"):
        bench._save_model_settings({"command_key": "retired", "config": {"budget_max_calls": 1}})


@pytest.mark.parametrize("entry", ["paper", "backtest"])
def test_product_factories_record_calls_past_an_exhausted_legacy_grant(tmp_path, monkeypatch, entry, *, isolated_profile_lease_factory):
    from aq_next.providers import budgeted
    from aq_next.paper_runtime_resources import _configured_model_client

    settings_profile = tmp_path / "settings"
    _save_usage_settings(settings_profile, isolated_profile_lease_factory=isolated_profile_lease_factory)
    profile_lease = isolated_profile_lease_factory(settings_profile)
    run_profile = settings_profile if entry == "paper" else settings_profile / "backtest-run"
    if entry == "backtest":
        run_profile.mkdir()
    grant_id = "model@1" if entry == "paper" else "backtest-model@1"
    account_id = "model-account" if entry == "paper" else "backtest-model-account"
    store = BudgetStore(run_profile / "model-budget.sqlite3", profile_lease=profile_lease)
    original = _grant(grant_id=grant_id, account_id=account_id, total="1", calls=1,
                      currency="USER_MODEL_CALL_UNITS")
    store.register_grant(original)
    store.reserve(grant_id, "legacy-used", "legacy-hash", "1", 16)
    opener = RecordingOpener()
    monkeypatch.setattr(budgeted, "_default_opener", opener)
    if entry == "paper":
        client, graph = _configured_model_client(run_profile, {
            "model_name": "local-test-model", "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "model_grant_id": grant_id, "model_grant_version": 1, "model_account_id": account_id,
        }, profile_lease=profile_lease)
        assert graph._enforce_budget is False
    else:
        client = Workbench(
            settings_profile, profile_lease=profile_lease
        )._backtest_model_client_factory()(run_profile, None)
    assert client.budget_status()["status"] == "TRACKING"
    client.complete("new-1", _messages())
    client.complete("new-2", _messages())
    client.complete("new-1", _messages())
    assert opener.calls == 2
    assert store.state(grant_id).used_calls == 3
    assert store.grant(grant_id).canonical() == original.canonical()
    # Current service capacity may change without rewriting the old grant or
    # introducing a second account that could escape its revocation.
    LLMSettingsStore(settings_profile, profile_lease=isolated_profile_lease_factory(settings_profile)).save({"max_output_tokens": 32, "max_input_bytes": 32_000})
    if entry == "paper":
        changed, _graph = _configured_model_client(run_profile, {
            "model_name": "local-test-model", "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "model_grant_id": grant_id, "model_grant_version": 1, "model_account_id": account_id,
        }, profile_lease=profile_lease)
    else:
        changed = Workbench(
            settings_profile, profile_lease=profile_lease
        )._backtest_model_client_factory()(run_profile, None)
    changed.complete("changed-capacity", _messages())
    assert json.loads(opener.requests[-1][0].data)["max_tokens"] == 32
    assert store.reservation(grant_id, "changed-capacity").output_token_limit == 32
    assert store.grant(grant_id).canonical() == original.canonical()
    with pytest.raises(BudgetedProviderError, match="INPUT_BYTES_LIMIT"):
        changed.complete("outside-current-input-capacity", [{"role": "user", "content": "x" * 32_000}])
    store.revoke_grant(grant_id)
    with pytest.raises(BudgetedProviderError, match="GRANT_REVOKED"):
        if entry == "paper":
            _configured_model_client(run_profile, {
                "model_name": "local-test-model", "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
                "model_grant_id": grant_id, "model_grant_version": 1, "model_account_id": account_id,
            }, profile_lease=profile_lease)
        else:
            Workbench(
                settings_profile, profile_lease=profile_lease
            )._backtest_model_client_factory()(run_profile, None)
    assert opener.calls == 3


def test_settings_inference_uses_durable_records_selected_model_and_idempotency(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    from aq_next.providers import budgeted

    _save_usage_settings(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    opener = RecordingOpener()
    monkeypatch.setattr(budgeted, "_default_opener", opener)
    bench = Workbench(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    first = {"command_key": "first", "model": "deep-test-model"}
    result = bench._test_model_settings(first, inference=True)
    assert result["model"] == "deep-test-model"
    assert json.loads(opener.requests[0][0].data)["model"] == "deep-test-model"
    store = BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "model-budget.sqlite3", parent=True))
    # This test account is separate from a bound Paper model account.
    with store._connect() as connection:
        grant_ids = [row[0] for row in connection.execute("SELECT grant_id FROM budget_grants")]
    assert len(grant_ids) == 1
    assert store.state(grant_ids[0]).used_calls == 1
    assert bench._test_model_settings(first, inference=True) == result
    bench._test_model_settings({"command_key": "second", "model": "local-test-model"}, inference=True)
    assert store.state(grant_ids[0]).used_calls == 2
    assert opener.calls == 2
    original = store.grant(grant_ids[0]).canonical()
    receipt = store.reservation(grant_ids[0], "settings-inference:first")
    LLMSettingsStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)).save({"max_output_tokens": 32, "max_input_bytes": 32_000})
    bench._test_model_settings({"command_key": "changed-capacity", "model": "local-test-model"}, inference=True)
    assert json.loads(opener.requests[-1][0].data)["max_tokens"] == 32
    assert store.state(grant_ids[0]).used_calls == 3
    assert store.grant(grant_ids[0]).canonical() == original
    assert store.reservation(grant_ids[0], "settings-inference:first") == receipt
    store.revoke_grant(grant_ids[0])
    LLMSettingsStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)).save({"max_output_tokens": 64, "max_input_bytes": 16_000})
    with pytest.raises(ValueError, match="GRANT_REVOKED"):
        bench._test_model_settings({"command_key": "revoked", "model": "local-test-model"}, inference=True)
    assert opener.calls == 3


def test_graph_calls_ignore_legacy_quotas_but_keep_the_workflow_bound(tmp_path, *, isolated_profile_lease_factory):
    from types import SimpleNamespace
    from aq_next.research.controlled_graph import ControlledGraphError, _GraphCallBudget

    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    store.register_grant(_grant(total="1", calls=1, currency="USER_MODEL_CALL_UNITS"))
    policy_hash = _usage_client(store, RecordingOpener())._effective_policy_hash
    callback = _GraphCallBudget(maximum=3, store=store, grant_id="model-main-v1",
                                worst_case_cost="2", output_token_limit=16,
                                run_id="graph", enforce_budget=False,
                                expected_policy_hash=policy_hash)
    response = SimpleNamespace(generations=[[SimpleNamespace(text="answer")]],
                               llm_output={"token_usage": {"completion_tokens": 4}})
    for index in range(3):
        callback.on_llm_start({}, ["controlled prompt"], run_id=f"call-{index}")
        callback.on_llm_end(response, run_id=f"call-{index}")
    assert store.state("model-main-v1").used_calls == 3
    with pytest.raises(ControlledGraphError, match="GRAPH_LLM_CALL_BUDGET_EXCEEDED"):
        callback.on_llm_start({}, ["controlled prompt"], run_id="outside-workflow")
    assert store.state("model-main-v1").used_calls == 3


def test_real_callback_manager_propagates_refusal_and_does_not_resend_a_graph_receipt(tmp_path, *, isolated_profile_lease_factory):
    from langchain_core.callbacks import CallbackManager
    from langchain_core.outputs import Generation, LLMResult
    from aq_next.research.controlled_graph import ControlledGraphError, _GraphCallBudget

    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    store.register_grant(_grant(total="1", calls=1, currency="USER_MODEL_CALL_UNITS"))
    policy_hash = _usage_client(store, RecordingOpener())._effective_policy_hash
    callback = _GraphCallBudget(maximum=2, store=store, grant_id="model-main-v1",
                                worst_case_cost="1", output_token_limit=16,
                                run_id="fixed-run", enforce_budget=False,
                                expected_policy_hash=policy_hash)
    manager = CallbackManager([callback])
    run = manager.on_llm_start({}, ["same prompt"])[0]
    run.on_llm_end(LLMResult(generations=[[Generation(text="answer")]],
                            llm_output={"token_usage": {"completion_tokens": 1}}))
    restarted = _GraphCallBudget(maximum=2, store=store, grant_id="model-main-v1",
                                 worst_case_cost="1", output_token_limit=16,
                                 run_id="fixed-run", enforce_budget=False,
                                 expected_policy_hash=policy_hash)
    with pytest.raises(ControlledGraphError, match="GRAPH_MODEL_REQUEST_ALREADY_RECORDED"):
        CallbackManager([restarted]).on_llm_start({}, ["same prompt"])
    assert store.state("model-main-v1").used_calls == 1
    independent = _GraphCallBudget(maximum=2, store=store, grant_id="model-main-v1",
                                   worst_case_cost="1", output_token_limit=16,
                                   run_id="independent-command", enforce_budget=False,
                                   expected_policy_hash=policy_hash)
    CallbackManager([independent]).on_llm_start({}, ["same prompt"])
    assert store.state("model-main-v1").used_calls == 2


def test_graph_dispatch_refuses_a_reservation_sealed_before_send(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    from langchain_core.callbacks import CallbackManager
    from aq_next.research.controlled_graph import ControlledGraphError, _GraphCallBudget

    store = BudgetStore(tmp_path / "usage.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "usage.sqlite3", parent=True))
    store.register_grant(_grant(total="1", calls=1, currency="USER_MODEL_CALL_UNITS"))
    policy_hash = _usage_client(store, RecordingOpener())._effective_policy_hash
    original_mark = store.mark_dispatched

    def seal_before_mark(grant_id, request_id):
        store.fail_reserved(grant_id, request_id, "CONTROLLED_RECOVERY_SEAL")
        return original_mark(grant_id, request_id)

    monkeypatch.setattr(store, "mark_dispatched", seal_before_mark)
    callback = _GraphCallBudget(store=store, grant_id="model-main-v1", worst_case_cost="1",
                                output_token_limit=16, run_id="sealed", enforce_budget=False,
                                expected_policy_hash=policy_hash)
    with pytest.raises(ControlledGraphError, match="GRAPH_MODEL_DISPATCH_NOT_AUTHORIZED"):
        CallbackManager([callback]).on_llm_start({}, ["prompt"])
    assert store.reservation("model-main-v1", "sealed:llm:1").status is ReservationStatus.FAILED


def test_vendor_model_uses_bounded_http_body_and_restores_the_scoped_factory(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    import os
    from types import SimpleNamespace
    from openai import APIConnectionError
    from aq_next.research.controlled_graph import ControlledGraphError, _graph_error_code, _graph_llm_scope
    from aq_next.providers import budgeted
    from aq_next.runtime_paths import resource_root

    monkeypatch.syspath_prepend(str(resource_root() / "vendor"))
    from tradingagents.llm_clients import create_llm_client
    module = SimpleNamespace(create_llm_client=create_llm_client)
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "controlled-prior-key")
    monkeypatch.setenv("OPENAI_API_KEY", "controlled-prior-key")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("NO_PROXY", "")
    sent = []

    payload = {
            "id": "controlled", "object": "chat.completion", "created": 0, "model": "local-test-model",
            "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "READY"}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }

    def controlled_transport(request, *, timeout):
        from test_budgeted_provider import FakeResponse
        class Response(FakeResponse):
            def close(self):
                self.closed = True
        assert request.full_url == "http://127.0.0.1:9999/v1/chat/completions"
        assert timeout == 2.0
        sent.append(len(request.data))
        return Response(payload)

    monkeypatch.setattr(budgeted, "_default_opener", controlled_transport)
    with _graph_llm_scope(module, base_url="http://127.0.0.1:9999/v1",
                          api_key="controlled-active-key", max_input_bytes=8192, timeout_seconds=2.0):
        llm = module.create_llm_client(provider="openai_compatible", model="local-test-model",
                                       base_url="http://127.0.0.1:9999/v1",
                                       max_retries=0, max_tokens=16).get_llm()
        assert llm.invoke("small input").content == "READY"
        assert len(sent) == 1
        with pytest.raises(APIConnectionError) as blocked:
            llm.invoke("x" * 8192)
        assert _graph_error_code(blocked.value) == "GRAPH_INPUT_BYTES_LIMIT"
        with pytest.raises(ControlledGraphError, match="GRAPH_MODEL_REDIRECT_NOT_ALLOWED"):
            llm.http_client.post("https://elsewhere.invalid/v1/chat/completions", json={})
        assert len(sent) == 1
        payload["choices"][0]["message"]["content"] = "x" * 2_000_000
        with pytest.raises(APIConnectionError) as oversized:
            llm.invoke("small input")
        assert isinstance(oversized.value.__cause__, ControlledGraphError)
        assert _graph_error_code(oversized.value) == "GRAPH_RESPONSE_TOO_LARGE"
        assert len(sent) == 2
        def timeout_transport(request, *, timeout):
            raise TimeoutError("controlled timeout")
        monkeypatch.setattr(budgeted, "_default_opener", timeout_transport)
        with pytest.raises(APIConnectionError) as expired:
            llm.invoke("small input")
        assert isinstance(expired.value.__cause__, ControlledGraphError)
        assert _graph_error_code(expired.value) == "GRAPH_MODEL_TIMEOUT"
        assert len(sent) == 2
        from openai import RateLimitError
        def rate_limited(request, *, timeout):
            assert timeout == 2.0
            sent.append(len(request.data))
            raise HTTPError(request.full_url, 429, "controlled rate limit", {}, io.BytesIO(b'{"error":{"message":"controlled"}}'))
        monkeypatch.setattr(budgeted, "_default_opener", rate_limited)
        with pytest.raises(RateLimitError) as limited:
            llm.invoke("small input")
        assert _graph_error_code(limited.value) == "REMOTE_RATE_LIMITED"
        assert len(sent) == 3
        from aq_next.research.controlled_graph import _GraphCallBudget
        store = BudgetStore(tmp_path / "rate-limit.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "rate-limit.sqlite3", parent=True))
        store.register_grant(_grant(currency="USER_MODEL_CALL_UNITS"))
        policy_hash = _usage_client(store, RecordingOpener())._effective_policy_hash
        recorder = _GraphCallBudget(store=store, grant_id="model-main-v1", worst_case_cost=Decimal("1"),
                                   output_token_limit=16, run_id="graph-rate-limit", enforce_budget=False,
                                   expected_policy_hash=policy_hash)
        recorder.on_llm_start(prompts=["small input"], run_id="limited")
        recorder.on_llm_error(limited.value, run_id="limited")
        reservation = store.reservation("model-main-v1", "graph-rate-limit:llm:1")
        assert reservation.status is ReservationStatus.FAILED
        assert reservation.error_code == "REMOTE_RATE_LIMITED"
    assert module.create_llm_client is create_llm_client
    assert os.environ["OPENAI_COMPATIBLE_API_KEY"] == "controlled-prior-key"
    assert os.environ["OPENAI_API_KEY"] == "controlled-prior-key"


def test_intermediate_settings_grant_cannot_create_a_new_active_account_after_revocation(tmp_path, *, isolated_profile_lease_factory):
    from aq_next.providers.configured_model import run_configured_inference_test

    _save_usage_settings(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    store = BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "model-budget.sqlite3", parent=True))
    old = _grant(grant_id="settings-model-0123456789abcdef@1", account_id="settings-model-account",
                 currency="USER_MODEL_CALL_UNITS")
    store.register_grant(old)
    store.revoke_grant(old.grant_id)
    config, key = LLMSettingsStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)).connection_settings()
    with pytest.raises(BudgetedProviderError, match="ACCOUNT_BUDGET_EXISTS"):
        run_configured_inference_test(
            tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path),
            config=config, api_key=key, request_id="refused", model=config.quick_model,
        )
    assert store.state(old.grant_id).active is False
    with pytest.raises(BudgetedProviderError, match="GRANT_NOT_FOUND"):
        store.grant("settings-model@1")


def test_deferred_local_keeps_tracking_status_and_exact_capacity_binding(tmp_path, *, isolated_profile_lease_factory):
    from aq_next.paper_runtime_resources import (
        PaperRuntimeResourceError, _deferred_model_client, _ensure_deferred_grant,
    )
    from aq_next.providers.local_llama import LOCAL_CONTEXT_TOKEN_CAPACITY

    config = {"model_grant_id": "local@1", "model_grant_version": 1,
              "model_account_id": "account", "model_provider_id": "PINNED_LOCAL",
              "model_name": "not-started"}
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = _ensure_deferred_grant(tmp_path, config, profile_lease=profile_lease)
    client = _deferred_model_client(tmp_path, config, profile_lease=profile_lease)
    # A deferred endpoint has no process-issued owner policy yet; its
    # non-dispatchable placeholder still shows the bounded local grant.
    assert client.budget_status()["status"] == "AVAILABLE"
    with pytest.raises(BudgetedProviderError, match="LOCAL_MODEL_NOT_STARTED"):
        client.complete("never-dispatched", _messages())
    assert store.state("local@1").used_calls == 0

    wider = BudgetStore(tmp_path / "invalid" / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "invalid" / "model-budget.sqlite3", parent=True))
    old = _grant(grant_id="local@1", account_id="account", tokens=512,
                 currency=LOCAL_CONTEXT_TOKEN_CAPACITY)
    from dataclasses import replace
    wider.register_grant(replace(old, max_input_bytes=128_000))
    with pytest.raises(PaperRuntimeResourceError, match="PAPER_MODEL_BUDGET_BINDING_MISMATCH"):
        _ensure_deferred_grant(
            tmp_path / "invalid", config,
            profile_lease=isolated_profile_lease_factory(tmp_path / "invalid"),
        )


def test_verified_local_client_records_past_old_quota_without_changing_process_checks(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    from aq_next.providers import budgeted
    from test_local_llama import CompletionOpener, _launch, _local_store

    # External launcher/process and model response are controlled test fixtures.
    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    try:
        store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
        opener = CompletionOpener()
        monkeypatch.setattr(budgeted, "_default_opener", opener)
        client = capability.create_budgeted_client(
            store=store, grant_id="local-model-v1", max_output_tokens=128,
            enforce_budget=False,
        )
        assert client.budget_status()["status"] == "TRACKING"
        assert store.grant("local-model-v1").max_calls == 2
        for index in range(3):
            client.complete(f"local-{index}", _messages())
        assert opener.calls == 3
        assert store.state("local-model-v1").used_calls == 3
        assert store.state("local-model-v1").reserved_cost == Decimal("0")
        assert all(
            store.reservation("local-model-v1", f"local-{index}").reserved_cost is None
            for index in range(3)
        )
        assert client.budget_status()["status"] == "TRACKING"
    finally:
        capability.close()


def test_verified_pinned_local_role_client_uses_original_model_call_grant_cost_and_records_usage(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory,
):
    from aq_next.paper_daily_configuration import local_daily_model_team_role_routes
    from aq_next.providers import budgeted
    from test_local_llama import CompletionOpener, _launch

    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    try:
        store_path = tmp_path / "role-budget.sqlite3"
        store = BudgetStore(
            store_path,
            profile_lease=isolated_profile_lease_factory(store_path, parent=True),
        )
        grant = _grant(account_id="local-role-account", currency="USER_MODEL_CALL_UNITS")
        store.register_grant(grant)
        routes = local_daily_model_team_role_routes(
            observed_at="2026-11-26T14:00:00+00:00",
        )
        source_config = {"team_role_routes": routes}
        store.ensure_model_usage_grant(
            grant.grant_id, grant.grant_version, grant.account_id,
            source_config=source_config, max_output_tokens=512, max_input_bytes=64_000,
        )
        policy_before = store.effective_policy(grant.grant_id)
        grant_before = store.grant(grant.grant_id).canonical()
        opener = CompletionOpener()
        monkeypatch.setattr(budgeted, "_default_opener", opener)

        client = capability.create_budgeted_client(
            store=store,
            grant_id=grant.grant_id,
            max_output_tokens=512,
            timeout_seconds=60.0,
            max_response_bytes=2_000_000,
            enforce_budget=True,
            usage_policy_source_config=source_config,
        )

        assert client.budget_status()["request_reservation_units"] is None
        assert client._request_worst_cost == store.grant(grant.grant_id).max_request_cost
        assert client._request_worst_cost != 4096
        completion = client.complete("pinned-role-question", _messages())
        assert completion.content
        assert opener.calls == 1
        assert store.state(grant.grant_id).used_calls == 1
        assert store.grant(grant.grant_id).canonical() == grant_before
        assert store.effective_policy(grant.grant_id).event_hash == policy_before.event_hash
    finally:
        capability.close()


def test_legacy_inference_http_route_uses_the_same_durable_recorder(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    from http.server import ThreadingHTTPServer
    import threading
    from types import SimpleNamespace
    from urllib.request import Request, urlopen
    from aq_next import web
    from aq_next.providers import budgeted

    _save_usage_settings(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    opener = RecordingOpener()
    monkeypatch.setattr(budgeted, "_default_opener", opener)

    class FixtureHandler(web.Handler):
        service = SimpleNamespace(llm_settings=LLMSettingsStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)))

    server = ThreadingHTTPServer(("127.0.0.1", 0), FixtureHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        request = Request(
            f"http://127.0.0.1:{server.server_port}/api/provider/inference-test",
            data=json.dumps({"command_key": "same-legacy-test"}).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": web._CSRF_TOKEN},
        )
        for _ in range(2):
            with urlopen(request, timeout=5) as response:
                assert json.loads(response.read())["status"] == "INFERENCE_COMPLETED"
        assert opener.calls == 1
        store = BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "model-budget.sqlite3", parent=True))
        with store._connect() as connection:
            rows = connection.execute("SELECT request_id, status FROM budget_reservations").fetchall()
        assert [(row[0], row[1]) for row in rows] == [("settings-inference:same-legacy-test", "SUCCEEDED")]
        from urllib.error import HTTPError
        for bad in ({}, {"command_key": ""}, {"command_key": 7}, {"command_key": "x" * 257}):
            invalid = Request(request.full_url, data=json.dumps(bad).encode(), headers=request.headers)
            with pytest.raises(HTTPError) as rejected:
                urlopen(invalid, timeout=5)
            assert rejected.value.code == 422
            assert json.loads(rejected.value.read())["error"] == "MODEL_TEST_REQUEST_INVALID"
        assert opener.calls == 1
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
