import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.research.account_comparison_chat import run_account_comparison_chat


def rows():
    return [{"account_id": account, "identity_verified": True, "status": "PARTIAL",
             "values": {"cash": cash, "valuation_time": time, "valuation_provenance": "IFIND original source metadata"},
             "field_reasons": {"drawdown": "DRAWDOWN_NOT_PROVIDED"}}
            for account, cash, time in [("b", "200.00", "2026-10-30T14:00:00+08:00"), ("a", "100.00", "2026-10-31T10:00:00+08:00")]]


class Model:
    def __init__(self, lease, callback=None):
        self.lease, self.callback, self.calls = lease, callback, []

    def complete(self, request_id, messages):
        thread = threading.get_ident()
        assert self.lease._active_operations.get(thread, 0) == 0
        assert self.lease._commit_operations.get(thread, 0) == 0
        self.calls.append((request_id, messages))
        if self.callback:
            content = self.callback()
        else:
            content = json.dumps({"reply": "两个账户的采样日期不同，当前资料不足以判断收益差异。", "limitations": ["回撤值未知"]}, ensure_ascii=False)
        return SimpleNamespace(content=content, model="controlled", provider_id="CONTROLLED", evidence_origin=None)


@pytest.fixture
def owner(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        counts = {"loader": 0, "guard": 0}
        def load():
            thread = threading.get_ident()
            assert lease._active_operations.get(thread, 0) == 0
            assert lease._commit_operations.get(thread, 0) == 0
            counts["loader"] += 1
            return rows()
        def guard():
            counts["guard"] += 1
            with lease.operation():
                lease.assert_owner()
        model = Model(lease)
        args = dict(store=store, command_key="comparison-original", message="比较这两个账户的资产估计与数据缺口",
                    account_ids=["b", "a"], comparison_loader=load, owner_account_id="active-owner",
                    configuration_digest="a" * 64, selection_binding_digest="c" * 64, model_client=model, model_ready=True,
                    model_name="controlled", model_reason=None, context_guard=guard)
        yield store, lease, model, counts, args


def test_original_turn_freezes_independent_sources_and_replay_never_samples_or_calls_model(owner):
    store, _lease, model, counts, args = owner
    first = run_account_comparison_chat(**args)
    assert first["outcome_status"] == "completed"
    assert first["account_ids"] == ["b", "a"]
    assert first["command_key"] == "comparison-original"
    assert first["execution_authority"] is False
    assert set(first) == {"schema", "command_key", "account_ids", "outcome_status", "reply", "limitations", "execution_authority"}
    repeated = run_account_comparison_chat(**{**args, "comparison_loader": lambda: pytest.fail("replay resampled")})
    assert repeated == first
    assert counts["loader"] == len(model.calls) == 1
    key = "COMPARE-" + hashlib.sha256(args["command_key"].encode()).hexdigest()
    persisted = store.request_messages(key)[0]["evidence"]["account_comparison_context"]
    assert persisted["accounts"][0]["values"]["cash"] == "200.00"
    assert persisted["accounts"][0]["values"]["drawdown"] is None
    assert persisted["accounts"][0]["values"]["valuation_time"] != persisted["accounts"][1]["values"]["valuation_time"]
    assert persisted["common_valuation_time_verified"] is False


@pytest.mark.parametrize("change", [{"account_ids": ["a", "b"]}, {"account_ids": ["a", "c"]},
                                    {"message": "不同的问题"}, {"owner_account_id": "another-owner"}, {"configuration_digest": "b" * 64}])
def test_same_key_changed_request_identity_is_not_replayed_or_reexecuted(owner, change):
    _store, _lease, model, counts, args = owner
    run_account_comparison_chat(**args)
    result = run_account_comparison_chat(**{**args, **change})
    assert result["outcome_status"] == "blocked"
    assert "STRATEGY_CHAT_COMMAND_CONFLICT" in result["limitations"]
    assert counts["loader"] == len(model.calls) == 1


def test_pending_duplicate_does_not_wait_for_model_or_hold_lease_and_store_commit(owner):
    store, lease, _model, counts, args = owner
    entered, release = threading.Event(), threading.Event()
    def answer():
        entered.set()
        assert release.wait(5)
        return json.dumps({"reply": "原资料不含完整估值，缺口仍需核对。", "limitations": []})
    model = Model(lease, answer)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(run_account_comparison_chat, **{**args, "model_client": model})
        try:
            assert entered.wait(3)
            pending = run_account_comparison_chat(**args)
            assert pending["outcome_status"] == "pending"
            assert counts["loader"] == len(model.calls) == 1
            saved = store.save_strategy(command_key="independent-draft", title="Controlled", content="独立草稿写入", base_version=0)
            assert saved["version"] == 1
        finally:
            release.set()
        assert future.result(timeout=3)["outcome_status"] == "completed"


def test_failed_model_is_durable_and_generic_error_does_not_expose_exception(owner):
    _store, lease, _model, counts, args = owner
    def failure():
        raise RuntimeError("sensitive endpoint or token text")
    model = Model(lease, failure)
    result = run_account_comparison_chat(**{**args, "model_client": model})
    assert result["outcome_status"] == "failed"
    assert "sensitive" not in json.dumps(result)
    assert run_account_comparison_chat(**args) == result
    assert len(model.calls) == counts["loader"] == 1


def test_not_ready_does_not_sample_or_invoke_model(owner):
    _store, _lease, model, counts, args = owner
    blocked = run_account_comparison_chat(**{**args, "model_ready": False})
    assert blocked["outcome_status"] == "blocked"
    assert run_account_comparison_chat(**args) == blocked
    assert counts["loader"] == len(model.calls) == 0


@pytest.mark.parametrize("message", ["为什么账户买入了股票？", "讨论调整风险上限的影响", "请比较并排序账户"])
def test_read_only_questions_about_trades_risk_and_comparison_are_allowed(owner, message):
    _store, _lease, model, counts, args = owner
    result = run_account_comparison_chat(**{**args, "message": message})
    assert result["outcome_status"] == "completed"
    assert result["execution_authority"] is False
    assert counts["loader"] == len(model.calls) == 1
    prompt = model.calls[0][1][-1]["content"]
    assert "策略或风险变更需由本人" in prompt
    assert "不得编造未提供的成交及原因" in prompt


def test_context_changed_during_model_wait_hides_answer_and_persists_failure(owner):
    store, lease, _model, _counts, args = owner
    valid = True
    def guard():
        if not valid:
            raise ValueError("ACCOUNT_COMPARISON_SCOPE_CHANGED")
    def answer():
        nonlocal valid
        valid = False
        return json.dumps({"reply": "不应展示的旧正文", "limitations": []})
    result = run_account_comparison_chat(**{**args, "context_guard": guard, "model_client": Model(lease, answer)})
    assert result["outcome_status"] == "blocked"
    assert "不应展示" not in json.dumps(result, ensure_ascii=False)
    valid = True
    replay = run_account_comparison_chat(**{**args, "context_guard": guard})
    assert replay["outcome_status"] == "failed"
    assert not any(row["sender_type"] == "AGENT" for row in store.messages())


@pytest.mark.parametrize("content", ['{"reply":"我已经为您买入股票","limitations":[]}',
                                    '{"reply":"本系统已调整风险","limitations":[]}',
                                    '{"reply":"分析","limitations":[],"action_proposal":{}}', 'not-json'])
def test_model_cannot_claim_execution_or_return_action_proposal(owner, content):
    store, lease, _model, _counts, args = owner
    result = run_account_comparison_chat(**{**args, "model_client": Model(lease, lambda: content)})
    assert result["outcome_status"] == "failed"
    assert not any(row["sender_type"] == "AGENT" for row in store.messages())


def test_unverified_source_does_not_contribute_assets_to_model_context(owner):
    store, _lease, _model, _counts, args = owner
    data = rows(); data[0]["identity_verified"] = False; data[0]["values"]["cash"] = "999999999"
    run_account_comparison_chat(**{**args, "comparison_loader": lambda: data})
    user = next(row for row in store.messages() if row["sender_type"] == "USER")
    projected = user["evidence"]["account_comparison_context"]["accounts"][0]
    assert projected["values"]["cash"] is None
    assert projected["field_reasons"]["cash"] == "SOURCE_VALUE_UNVERIFIED"


def test_changed_catalog_selection_binding_blocks_old_answer_without_resampling(owner):
    _store, _lease, model, counts, args = owner
    assert run_account_comparison_chat(**args)["outcome_status"] == "completed"
    changed = run_account_comparison_chat(**{**args, "selection_binding_digest": "d" * 64})
    assert changed["outcome_status"] == "blocked"
    assert "STRATEGY_CHAT_COMMAND_CONFLICT" in changed["limitations"]
    assert counts["loader"] == len(model.calls) == 1


def test_interrupted_original_turn_reopens_as_pending_without_sampling_or_model(tmp_path):
    def interrupt():
        raise SystemExit("controlled model interruption")
    with ProfileLease.acquire(tmp_path) as lease:
        args = dict(store=StrategyWorkspaceStore(tmp_path, profile_lease=lease), command_key="interrupted-original",
                    message="解释原资料缺口", account_ids=["b", "a"], comparison_loader=rows,
                    owner_account_id="active-owner", configuration_digest="a" * 64, selection_binding_digest="c" * 64,
                    model_client=Model(lease, interrupt), model_ready=True, context_guard=lambda: None)
        with pytest.raises(SystemExit):
            run_account_comparison_chat(**args)
    with ProfileLease.acquire(tmp_path) as lease:
        model = Model(lease)
        replay = run_account_comparison_chat(**{**args, "store": StrategyWorkspaceStore(tmp_path, profile_lease=lease),
            "model_client": model, "comparison_loader": lambda: pytest.fail("interrupted retry resampled")})
        assert replay["outcome_status"] == "pending"
        assert not model.calls


def test_uppercase_unknown_exception_text_is_not_a_public_reason(owner):
    _store, lease, _model, _counts, args = owner
    def fail():
        raise RuntimeError("UPPERCASE_PRIVATE_VALUE")
    result = run_account_comparison_chat(**{**args, "model_client": Model(lease, fail)})
    assert result["outcome_status"] == "failed"
    assert "UPPERCASE_PRIVATE_VALUE" not in json.dumps(result)
    assert "ACCOUNT_COMPARISON_MODEL_FAILED" in result["limitations"]
