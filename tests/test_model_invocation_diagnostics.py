import ssl
from urllib.error import HTTPError, URLError

import pytest

from aq_next.providers.budgeted import BudgetedProviderError
from aq_next.providers.invocation_diagnostics import classify_model_exception


@pytest.mark.parametrize(("exc", "code", "status", "eligible"), [
    (HTTPError("https://example.invalid/private", 401, "private-secret", {}, None), "AUTH_INVALID", 401, False),
    (HTTPError("https://example.invalid/private", 400, "private-secret", {}, None), "REQUEST_INVALID", 400, False),
    (HTTPError("https://example.invalid/private", 402, "private-secret", {}, None), "QUOTA_EXHAUSTED", 402, False),
    (HTTPError("https://example.invalid/private", 429, "private-secret", {}, None), "RATE_LIMITED", 429, True),
    (HTTPError("https://example.invalid/private", 503, "private-secret", {}, None), "UPSTREAM_5XX", 503, True),
    (URLError(ssl.SSLCertVerificationError("private-secret")), "SSL_CERT_ERROR", None, False),
    (URLError(TimeoutError("private-secret")), "NETWORK_TIMEOUT", None, False),
    (BudgetedProviderError("INPUT_BYTES_LIMIT", "private-secret"), "CONTEXT_OVERFLOW", None, False),
    (BudgetedProviderError("BUDGET_EXHAUSTED", "private-secret"), "LOCAL_BUDGET_CAP", None, False),
    (BudgetedProviderError("REQUEST_INVALID", "private-secret"), "REQUEST_INVALID", None, False),
    (BudgetedProviderError("RESULT_UNKNOWN", "private-secret"), "RESULT_UNKNOWN", None, False),
])
def test_classifies_without_raw_message(exc, code, status, eligible):
    result = classify_model_exception(exc)
    assert result.error_code.value == code and result.http_status == status
    assert result.fallback_eligible is eligible
    assert "private" not in repr(result)


@pytest.mark.parametrize(("status", "retry"), [(429, True), (503, True), (400, False), (401, False), ("unknown", False)])
def test_read_only_fallback_switches_once_without_replaying_tool_exchange(status, retry):
    from aq_next.providers.invocation_diagnostics import ReadOnlyModelFailover

    trace = []
    messages = [{"role": "user", "content": "已有研究证据"}]

    def primary(received, remaining, **kwargs):
        trace.append(("primary", received, remaining, kwargs))
        if status == "unknown":
            raise BudgetedProviderError("RESULT_UNKNOWN", "synthetic do not resend")
        raise HTTPError("https://example.invalid", status, "", {}, None)

    def backup(received, remaining, **kwargs):
        trace.append(("backup", received, remaining, kwargs))
        if len(trace) > 2:
            raise HTTPError("https://example.invalid", 503, "", {}, None)
        return "备用报告"

    def find_backup():
        return backup, "approved-model"

    invoke = ReadOnlyModelFailover(primary, find_backup, lambda: 10.0)
    if retry:
        assert invoke(messages, 8, schemas=None) == "备用报告"
        with pytest.raises(HTTPError):
            invoke(messages, 8, schemas=None)
        assert [item[0] for item in trace] == ["primary", "backup", "backup"]
        assert invoke.backup_model == "approved-model"
    else:
        with pytest.raises(BudgetedProviderError if status == "unknown" else HTTPError):
            invoke(messages, 8, schemas=None)
        assert [item[0] for item in trace] == ["primary"]
        assert invoke.trace is None
    assert all(item[1] is messages and item[2] == 8 and item[3] == {"schemas": None} for item in trace)


@pytest.mark.parametrize("case", ["approved", "revoked", "not_selected"])
def test_scheduled_agent_wires_only_an_independently_approved_backup(tmp_path, monkeypatch, case):
    approved = case == "approved"
    from dataclasses import dataclass
    from types import SimpleNamespace

    from aq_next import sandbox_agent_runtime as agent, sandbox_multi_agent as team_module
    from aq_next.providers import budgeted, configured_model

    @dataclass
    class Config:
        timeout: int = 30
        reasoning_effort: str | None = None

    calls = []
    picks = {
        name: {"service_id": name, "model": name + "-model", "connection_id": name + "-id", "remote": True}
        for name in ("main", "backup")
    }

    def bind(selector):
        def check(config, key):
            calls.append(("grant", selector["service_id"]))
            assert key == selector["service_id"]

        return {**selector, "allow_remote": True, "_cloud_grant_check": check}

    class Team:
        def sandbox_cloud_permissions(self, *_):
            return {"grants": [{**picks["backup"], "weixin": True}]}

        def bind_cloud_context(self, _settings, selector, *, weixin):
            assert weixin
            return bind(selector) if approved else selector

        def status(self):
            return {}

        from threading import Lock
        _lock = Lock()

        def _load_unlocked(self):
            return {}

    class Client:
        protocol = "openai-chat-completions"
        timeout_seconds = 30

        def __init__(self, service):
            self.service = service

        def prepare_request(self, messages, **kwargs):
            assert messages[1]["content"] == "脱敏证据"
            return SimpleNamespace(body_digest="digest")

        def complete_with_metadata(self, _request_id, _messages, **kwargs):
            assert kwargs["pre_dispatch_guard"]() is None
            calls.append(("dispatch", self.service))
            if self.service == "main":
                raise BudgetedProviderError("REMOTE_RATE_LIMITED", "must not expose response body")
            return SimpleNamespace(receipt=SimpleNamespace(content="备用结论", output_tokens=5), input_tokens=7)

    class Capability:
        def __init__(self, _config, key):
            self.key = key

        def create_usage_client(self, **kwargs):
            return Client(self.key)

    def drive(_goal, **kwargs):
        request = [{"role": "system", "content": "仅限研究"}, {"role": "user", "content": "脱敏证据"}]
        try:
            turn = kwargs["native_invoker"](request, None, 9)
        except BudgetedProviderError:
            return {"status": "FAILED"}
        return {"status": "SUCCESS", "reply": turn.content["content"]}

    monkeypatch.setattr(budgeted, "BudgetStore", lambda *_args, **_kwargs: object())
    monkeypatch.setattr(configured_model, "ConfiguredModelCapability", Capability)
    monkeypatch.setattr(team_module, "_resolve_model_route",
                        lambda _settings, requested_service, **_: (Config(), requested_service, picks[requested_service]))
    monkeypatch.setattr(agent, "_local_tools", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(agent, "_business_callbacks", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(agent, "run_sandbox_agent_turn", drive)
    grant = bind(picks["main"])
    if case != "not_selected":
        grant["_research_backup"] = picks["backup"]
    result = agent.run_configured_sandbox_agent_turn(
        "研究", sandbox_store=object(), team_store=Team(), payload=grant,
        read_only=True, task_mode="scheduled",
        runtime={"settings_store": object(), "profile_root": tmp_path, "profile_lease": object(),
                 "thread_context": grant, "pingan_client": object()},
    )
    sent = [service for event, service in calls if event == "dispatch"]
    attempts = result["model_attempts"]
    assert [row["error_code"] for row in attempts] == (["RATE_LIMITED", None] if approved else ["RATE_LIMITED"])
    assert [row["fallback_used"] for row in attempts] == ([False, True] if approved else [False])
    assert len({row["trace_id"] for row in attempts}) == len(attempts)
    assert all(row["phase"] == "DISPATCH" and row["trace_id"].startswith("sandbox-agent:") for row in attempts)
    assert sent == (["main", "backup"] if approved else ["main"])
    if approved:
        assert result["model"] == "backup-model" and result["fallback_trace"] == {"trigger": "RATE_LIMITED"}
        assert result["reply"] == "备用结论"
    else:
        assert result["status"] == "FAILED" and "fallback_trace" not in result


@pytest.mark.parametrize("entry", ["desktop", "scheduled"])
@pytest.mark.parametrize("code", ["SANDBOX_TASK_TIMEOUT", "DISPATCH_MODEL_RATE_LIMITED"])
def test_scheduled_slot_never_replays_a_failed_model_turn(tmp_path, entry, code):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from aq_next import sandbox_scheduled_tasks as scheduler
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    team = SandboxMultiAgentStore(tmp_path, "qa")
    now = datetime(2026, 12, 8, 9, 50, tzinfo=ZoneInfo("Asia/Shanghai"))
    task = scheduler.manage_scheduled_tasks(team, {
        "action": "create", "goal": "只读研究", "schedule_kind": "daily",
        "calendar": "calendar_day", "run_time": "09:50",
    }, now=now)["task"]
    calls = []

    def provider_boundary(scheduled_task):
        calls.append(scheduled_task["task_id"])
        if len(calls) > 1:
            return {"status": "SUCCESS", "reply": "重复调用不应掩盖首个失败"}
        if code == "SANDBOX_TASK_TIMEOUT":
            raise TimeoutError()
        return {"status": "FAILED", "error_code": code, "reply": "已达到本轮模型调用上限。"}

    if entry == "desktop":
        result = scheduler.manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]},
                                                  run_agent=provider_boundary, now=now)["run"]
    else:
        [result] = scheduler.run_due_scheduled_tasks(team, run_agent=provider_boundary, now=now)
    assert calls == [task["task_id"]]
    assert result["status"] == "FAILED" and result["error_code"] == code
    [reopened] = SandboxMultiAgentStore(tmp_path, "qa").status()["scheduled_task_runs"]
    assert reopened["run_id"] == result["run_id"] and reopened["error_code"] == code
    assert scheduler.run_due_scheduled_tasks(team, run_agent=provider_boundary, now=now) == []


@pytest.mark.parametrize("boundary", ["constructor", "prepare_request"])
def test_prepare_failure_keeps_one_safe_persisted_receipt_without_dispatch(tmp_path, monkeypatch, boundary):
    import json
    from dataclasses import dataclass
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from aq_next import sandbox_agent_runtime as agent, sandbox_multi_agent as team_module
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.providers import budgeted, configured_model
    from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks
    from aq_next.weixin_delivery import format_scheduled_receipt

    secret = "SYNTHETIC_TOKEN_MUST_NOT_LEAK"
    calls = []

    @dataclass
    class Config:
        timeout: int = 30
        reasoning_effort: str | None = None
        provider_type: str = "openai-compatible"
        protocol: str = "openai-chat-completions"

    class Capability:
        protocol = "openai-chat-completions"

        def __init__(self, _config, key):
            assert key == secret
            calls.append("constructor")
            if boundary == "constructor":
                raise configured_model.ConfiguredModelError("MODEL_ENDPOINT_INVALID",
                                                           f"https://example.invalid/{secret}")

        def create_usage_client(self, **_):
            return self

        def prepare_request(self, _messages, **_):
            calls.append("prepare")
            raise BudgetedProviderError("REQUEST_INVALID", secret)

        def complete_with_metadata(self, *_args, **_kwargs):
            pytest.fail("a failed preparation must not reach dispatch")

    monkeypatch.setattr(configured_model, "ConfiguredModelCapability", Capability)
    monkeypatch.setattr(budgeted, "BudgetStore", lambda *_a, **_kw: object())
    monkeypatch.setattr(team_module, "_resolve_model_route", lambda *_a, **_kw:
                        (Config(), secret, {"model": "demo", "service_id": "default", "remote": False}))
    monkeypatch.setattr(agent, "_business_callbacks", lambda *_a, **_kw: {})
    monkeypatch.setattr(agent, "_local_tools", lambda *_a, **_kw: {})
    now = datetime(2026, 12, 8, 14, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
    team = team_module.SandboxMultiAgentStore(tmp_path, "qa")
    sandbox = LocalSandboxStore(tmp_path, "qa")
    task = manage_scheduled_tasks(team, {"action": "create", "goal": "合成只读任务",
        "schedule_kind": "daily", "calendar": "calendar_day", "run_time": "14:30"}, now=now)["task"]
    direct = []

    def run(_task):
        run_id = team.status()["scheduled_task_runs"][-1]["run_id"]
        out = agent.run_configured_sandbox_agent_turn(
            "合成只读任务", sandbox_store=sandbox, team_store=team, payload={}, read_only=True,
            task_mode="scheduled", runtime={"settings_store": object(), "profile_root": tmp_path,
                "profile_lease": object(), "run_id": run_id, "pingan_client": object()},
        )
        direct.append(out)
        return out

    receipt = manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]},
                                     now=now, run_agent=run)["run"]
    assert len(direct) == 1 and receipt["status"] == "FAILED"
    if boundary == "constructor":
        assert direct[0]["model_diagnostic"]["stage"] == "PREPARE"
    [row] = receipt["model_attempts"]
    assert row["stage"] == "PREPARE" and row["run_id"] == receipt["run_id"]
    assert row["safe_code"] == "REQUEST_INVALID" and row["attempt_id"] == row["trace_id"]
    assert row["provider_label"] == "openai-compatible" and row["latency_ms"] >= 0
    assert calls == (["constructor"] if boundary == "constructor" else ["constructor", "prepare"])
    reopened = team_module.SandboxMultiAgentStore(tmp_path, "qa").status()["scheduled_task_runs"]
    trace = format_scheduled_receipt(("trace", receipt["run_id"]), reopened)
    assert "主模准备 · REQUEST_INVALID" in trace and row["attempt_id"] in trace
    assert secret not in json.dumps([direct, reopened, trace], ensure_ascii=False)
