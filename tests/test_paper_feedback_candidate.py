from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import json

import pytest

from aq_next.research.account_review import AccountReviewService
from aq_next.research.strategy_summary import StrategySummaryService
from aq_next.strategy_workspace import StrategyWorkspaceError, StrategyWorkspaceStore
from aq_next.strategy_optimization import (
    StrategyOptimizationDirectory, StrategyOptimizationError, StrategyOptimizationService, _digest,
)


@pytest.fixture
def observed_feedback(tmp_path, monkeypatch):
    import _lease_support
    import test_research_team_v2_five_roles as team_fixtures
    import test_runtime_chain as chain
    from test_paper_partial_coordinator_v6 import _bar

    _lease_support.open_for(tmp_path)
    monkeypatch.setattr(team_fixtures, "NOW", "2026-09-15T10:00:02+08:00")
    monkeypatch.setattr(team_fixtures, "DONE", "2026-09-15T10:00:10+08:00")
    monkeypatch.setattr(team_fixtures, "TASK_EXPIRES", "2026-09-15T10:05:00+08:00")
    try:
        runtime, snapshot, clock, policy, _client = chain._feedback_runtime(
            tmp_path, partial=True, team_v2=True,
        )
        clock.value = "2026-09-15T10:00:00+08:00"
        original = runtime._evidence

        def evidence_with_controlled_news(snapshot, instruments):
            evidence, refs = original(snapshot, instruments)
            for instrument in instruments:
                ref = "candidate-controlled-news:" + instrument
                evidence["entries"].append({
                    "evidence_ref": ref, "kind": "NEWS_ANNOUNCEMENT", "instrument_id": instrument,
                    "value": {"status": "NO_EVENT", "available_at": "2026-09-14T17:59:00+08:00",
                              "coverage_start": "2026-09-14", "coverage_end": "2026-09-14", "events": []},
                })
                refs += (ref,)
            return evidence, refs

        monkeypatch.setattr(runtime, "_evidence", evidence_with_controlled_news)
        result = runtime.research_snapshot(
            snapshot, task_id="candidate-observation", symbols=("600519.SH",), mode="PAPER",
            expires_at=datetime.fromisoformat("2026-09-15T10:05:00+08:00"),
        )
        clock.value = result.research_completed_at
        accepted = chain._accept(runtime, result, "2026-09-15")
        order = runtime.read_ledger()["orders"][accepted["order_id"]]
        bar = _bar(policy, order, volume=10000, price="10.00", index=1, day="2026-09-15")
        clock.value = bar["available_at"]
        receipt = runtime.confirm("candidate-original-fill", accepted["order_id"], bar)
        assert receipt["state"] == "FILLED"
        root, lease = runtime._profile_dir, runtime.profile_lease
        workspace = StrategyWorkspaceStore(root, profile_lease=lease)
        review_owner = AccountReviewService(
            root, lease, account_id="feedback-account", ledger=runtime._ledger,
            team_record_store=runtime._team_record_store, strategy_store=workspace,
            clock=lambda: datetime.fromisoformat("2026-09-16T10:00:00+08:00"),
        )
        review = review_owner.generate("2026-09-15")
        summary_owner = StrategySummaryService(
            root, lease, account_id="feedback-account", ledger=runtime._ledger,
            strategy_store=workspace, report_owner=runtime._team_record_store,
        )
        summary = summary_owner.generate("2026-09-15", "2026-09-15")
        request = {
            "runtime": runtime, "account_id": "feedback-account", "configuration_digest": "sha256:" + "f" * 64,
            "strategy_version": "B-SYNTHETIC@1", "review_id": review["review_id"],
            "summary_id": summary["summary_id"], "run_id": result.team_run_id,
        }
        yield workspace, request, runtime, result, receipt, review_owner, summary_owner
    finally:
        chain._close_schedulers()
        _lease_support.clear()


def test_original_paper_review_and_team_evidence_are_read_only_and_not_profit(observed_feedback):
    workspace, request, runtime, result, receipt, _reviews, _summaries = observed_feedback
    ledger_before = runtime.read_ledger()
    session_before = runtime._session_store.load()
    team_before = runtime._team_record_store.archive_binding_records()
    evidence = workspace.read_paper_feedback_evidence(**request)
    assert evidence["research"]["run_id"] == result.team_run_id
    assert evidence["research"]["result_id"] == result.result_id
    assert evidence["research"]["data_origin"] == "OBSERVED_FREE"
    assert evidence["improvement"] == "NOT_EVALUATED"
    assert evidence["realized_pnl"] is None
    assert evidence["summary"]["status"] == "PARTIAL"
    assert evidence["fills"][0]["order_id"] == receipt["order_id"]
    assert evidence["fills"][0]["fees"] == receipt["result"]["fees"]
    assert evidence["fills"][0]["realized_pnl"] is None
    assert workspace.read_paper_feedback_evidence(**request) == evidence
    assert runtime.read_ledger() == ledger_before
    assert runtime._session_store.load() == session_before
    assert runtime._team_record_store.archive_binding_records() == team_before
    assert not workspace.path.exists()  # Reading evidence does not create candidate storage.


def test_feedback_rejects_foreign_missing_unbound_and_synthetic_evidence(observed_feedback, monkeypatch):
    workspace, request, runtime, _result, _receipt, _reviews, _summaries = observed_feedback
    before = runtime.read_ledger()
    for field, value, code in (
        ("account_id", "another-account", "PAPER_FEEDBACK_REPORT_NOT_FOUND"),
        ("review_id", "AR-missing", "PAPER_FEEDBACK_REPORT_NOT_FOUND"),
        ("run_id", "another-run", "PAPER_FEEDBACK_RESEARCH_NOT_FOUND"),
        ("configuration_digest", "sha256:" + "e" * 64, "PAPER_FEEDBACK_CONFIGURATION_MISMATCH"),
    ):
        with pytest.raises(StrategyWorkspaceError, match=code):
            workspace.read_paper_feedback_evidence(**{**request, field: value})
    # The original Runtime verifier still runs: replacing an original Team row
    # with a profile-only/missing one must not be accepted from the saved report.
    with monkeypatch.context() as scoped:
        scoped.setattr(runtime._team_record_store, "get_binding", lambda *_: None)
        with pytest.raises(Exception, match="PAPER_SESSION_RECOVERY_FAILED"):
            workspace.read_paper_feedback_evidence(**request)
    original_ledger = runtime.read_ledger
    with monkeypatch.context() as scoped:
        scoped.setattr(runtime, "read_ledger", lambda: {**original_ledger(), "origin": "SYNTHETIC"})
        with pytest.raises(StrategyWorkspaceError, match="PAPER_FEEDBACK_OBSERVATION_REQUIRED"):
            workspace.read_paper_feedback_evidence(**request)
    assert runtime.read_ledger() == before


@pytest.fixture
def candidate_host(tmp_path, monkeypatch):
    from test_executable_preset_service import preset_host
    import test_paper_account_config_v6_static as config6_fixture

    original = config6_fixture._minimal6
    original_policy = config6_fixture.paper_default_policy_from_config

    def approved_policy(**kwargs):
        return original_policy(**{**kwargs, "max_position_lots": 5, "max_cash_fraction": "0.20"})

    def approved_risk(**kwargs):
        minimal = original(**kwargs)
        minimal.update(max_position_lots=5, max_cash_fraction="0.20")
        return minimal

    monkeypatch.setattr(config6_fixture, "paper_default_policy_from_config", approved_policy)
    monkeypatch.setattr(config6_fixture, "_minimal6", approved_risk)
    yield from preset_host.__wrapped__(tmp_path, monkeypatch)


def _append_home_feedback_turn(workspace, account_id, text):
    request_id = "HOME-" + hashlib.sha256(text.encode("utf-8")).hexdigest()
    reference = {
        "schema": "AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1",
        "account_id": account_id,
        "request_id": request_id,
    }
    response = {
        "reply": "已记录本账户的策略变更讨论。",
        "action_proposal": None,
        "blockers": [],
        "strategy_feedback_requested": True,
        "strategy_feedback_reference": reference,
    }
    evidence = {"home_conversation": {"origin": "MODEL", "response": response}}
    workspace.append_message(
        session_id="default", channel="room", sender_type="USER", sender_id="user",
        sender_name="你", content=text, evidence=evidence, request_id=request_id,
    )
    workspace.append_message(
        session_id="default", channel="room", sender_type="AGENT", sender_id="home_model",
        sender_name="首页助手", content=response["reply"], evidence=evidence,
        request_id=request_id + ":assistant",
    )
    return reference


def test_feedback_goal_is_read_from_saved_home_turn_and_bound_to_durable_candidate(candidate_host, monkeypatch):
    profile, lease, bootstrap, body, workspace, presets = candidate_host
    app = bootstrap.paper_application
    goal_text = "请把下轮研究收窄到已保存研究明确覆盖的核心方向，不要放宽风险。"
    reference = _append_home_feedback_turn(workspace, body["account_id"], goal_text)
    evidence = {
        "schema": "AQN-PAPER-FEEDBACK-EVIDENCE/1", "account_id": body["account_id"],
        "configuration_digest": "sha256:" + body["digest"], "strategy_version": body["strategy_version"],
        "review": {"review_id": "AR-goal"}, "summary": {"summary_id": "STRATSUM-goal"},
        "research": {"run_id": "run-goal"}, "fills": [], "realized_pnl": None,
        "improvement": "NOT_EVALUATED", "evidence_digest": "sha256:" + "c" * 64,
    }
    evidence_refs = {"review_id": "AR-goal", "summary_id": "STRATSUM-goal", "run_id": "run-goal"}
    monkeypatch.setattr(workspace, "read_paper_feedback_evidence", lambda **_request: deepcopy(evidence))
    proposals = []
    legacy_proposals = []

    def proposal(_request_id, messages):
        proposals.append(deepcopy(messages))
        return json.dumps({"changes": {"research_universe_max": 4}, "unsupported": []})

    def legacy_proposal(request_id, messages):
        legacy_proposals.append((request_id, deepcopy(messages)))
        pytest.fail("validated PAPER_FEEDBACK must use its dedicated callback")

    def forbidden(*_args, **_kwargs):
        pytest.fail("PAPER_FEEDBACK must not submit a backtest or activate")

    service = StrategyOptimizationService(
        workspace=workspace, account_id=body["account_id"], preset_service=presets,
        submit_backtest=forbidden, submission_status=forbidden, backtest_status=forbidden,
        backtest_report=forbidden, propose_changes=legacy_proposal,
        propose_paper_feedback=proposal, background=False,
    )
    request = {
        "command_key": "feedback-goal-bound", "title": "核心研究范围调整",
        "mode": "PAPER_FEEDBACK", "user_confirmed": True, "evidence": evidence_refs,
        "goal_reference": reference,
    }
    result = service.create_batch(request)
    assert result["status"] == "WAITING_FOR_APPROVAL"
    expected_goal_digest = _digest({
        "account_id": body["account_id"], "reference": reference, "text": goal_text,
    })
    assert result["requested_goal"] == {
        "text": goal_text, "source": "SAVED_HOME_CONVERSATION",
        "digest": expected_goal_digest,
    }
    model_input = json.loads(proposals[0][1]["content"])
    assert model_input["title"] == request["title"]
    assert model_input["requested_change"] == {
        "text": goal_text, "source": "SAVED_HOME_CONVERSATION",
    }
    created = next(row for row in service._require_batch(result["batch_id"])
                   if row["event_type"] == "BATCH_CREATED")
    assert created["data"]["request"]["goal_reference"] == reference
    assert created["data"]["request"]["user_goal"] == goal_text
    assert created["data"]["request"]["goal_digest"] == result["requested_goal"]["digest"]
    assert service.create_batch(request) == result
    assert len(proposals) == 1
    assert legacy_proposals == []

    changed_reference = _append_home_feedback_turn(
        workspace, body["account_id"], "把下一轮研究方向切换到另一组证券。",
    )
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_COMMAND_REUSE_CONFLICT"):
        service.create_batch({**request, "goal_reference": changed_reference})
    with pytest.raises(StrategyOptimizationError, match="PAPER_FEEDBACK_GOAL_ACCOUNT_MISMATCH"):
        service._resolve_feedback_goal({**reference, "account_id": "another-account"})

    unsupported_reference = _append_home_feedback_turn(
        workspace, body["account_id"], "请提高模拟账户的风险上限。",
    )
    unsupported_service = StrategyOptimizationService(
        workspace=workspace, account_id=body["account_id"], preset_service=presets,
        submit_backtest=forbidden, submission_status=forbidden, backtest_status=forbidden,
        backtest_report=forbidden,
        propose_changes=lambda *_args: json.dumps({
            "changes": {}, "unsupported": ["修改账户风险上限不在支持范围内。"],
        }),
        background=False,
    )
    before = len(workspace.list_executable_presets(expected_account_id=body["account_id"]))
    unsupported = unsupported_service.create_batch({
        **request, "command_key": "feedback-goal-unsupported", "title": "风险上限调整",
        "goal_reference": unsupported_reference,
    })
    assert unsupported["status"] == "BLOCKED"
    assert unsupported["reason_code"] == "PAPER_FEEDBACK_GOAL_UNSUPPORTED"
    assert unsupported["unsupported_goal_items"] == ["修改账户风险上限不在支持范围内。"]
    assert unsupported["candidates"] == []
    assert len(workspace.list_executable_presets(expected_account_id=body["account_id"])) == before


def test_original_preset_candidate_waits_for_approval_and_recovers_lost_archive(candidate_host, monkeypatch):
    profile, lease, bootstrap, body, workspace, presets = candidate_host
    app = bootstrap.paper_application
    # Evidence-owner slice is covered above with original Session/Team/Ledger.
    # Here a controlled read DTO isolates the actual preset/approval owners;
    # it is not represented as a real account observation or model response.
    evidence = {
        "schema": "AQN-PAPER-FEEDBACK-EVIDENCE/1", "account_id": body["account_id"],
        "configuration_digest": "sha256:" + body["digest"], "strategy_version": body["strategy_version"],
        "review": {"review_id": "AR-controlled"}, "summary": {"summary_id": "STRATSUM-controlled"},
        "research": {"run_id": "run-controlled"}, "fills": [], "realized_pnl": None,
        "improvement": "NOT_EVALUATED", "evidence_digest": "sha256:" + "b" * 64,
    }
    refs = {"review_id": "AR-controlled", "summary_id": "STRATSUM-controlled", "run_id": "run-controlled"}
    input_request = {"command_key": "feedback-candidate", "title": "受控原owner候选", "mode": "PAPER_FEEDBACK",
                     "user_confirmed": True, "evidence": refs}
    reads, proposals = [], []

    def read_evidence(**request):
        assert request == {"runtime": app._runtime, "account_id": body["account_id"],
                           "configuration_digest": "sha256:" + body["digest"],
                           "strategy_version": body["strategy_version"], **refs}
        reads.append(request)
        return deepcopy(evidence)

    monkeypatch.setattr(workspace, "read_paper_feedback_evidence", read_evidence)

    def proposal(request_id, messages):
        proposals.append((request_id, deepcopy(messages)))
        assert json.loads(messages[1]["content"])["evidence"] == evidence
        return json.dumps({"changes": {"research_universe_max": 1}, "unsupported": []})

    def forbidden(*_args, **_kwargs):
        pytest.fail("feedback must not run backtests or activate")

    def service():
        return StrategyOptimizationService(workspace=workspace, account_id=body["account_id"],
            preset_service=presets, submit_backtest=forbidden, submission_status=forbidden,
            backtest_status=forbidden, backtest_report=forbidden, propose_changes=proposal, background=False)

    financial = app._runtime.read_ledger()
    config_bytes = (profile / "paper-account-config.json").read_bytes()
    scheduler_before = app._scheduler.status()
    original_create = presets.create_optimization_candidate

    def fail_after_original_preset(request):
        original_create(request)
        raise OSError("controlled response lost after original preset commit")

    optimizer = service()
    with monkeypatch.context() as scoped:
        scoped.setattr(presets, "create_optimization_candidate", fail_after_original_preset)
        first = optimizer.create_batch(input_request)
    assert first["status"] == "BLOCKED" and first["reason_code"] == "PAPER_FEEDBACK_UNAVAILABLE"
    assert first["resume"]["allowed"] is True
    assert first["resume"]["mode"] == "REUSE_DURABLE_PAPER_FEEDBACK"
    assert len(workspace.list_executable_presets(expected_account_id=body["account_id"])) == 1
    assert len(proposals) == 1
    # Reconstructed service uses durable proposal and the original owner's
    # deterministic command; it must not spend a second model call/version.
    optimizer = service()
    ready = optimizer.resume_batch(first["batch_id"])
    assert ready["status"] == "WAITING_FOR_APPROVAL", ready
    assert ready["resume"]["allowed"] is False
    assert ready["resume"]["reason_code"] == "OPTIMIZATION_BATCH_FINISHED"
    assert len(proposals) == 1 and len(ready["candidates"]) == 1
    candidate = ready["candidates"][0]
    assert candidate["typed_configuration"]["max_position_lots"] == 5
    assert candidate["typed_configuration"]["max_cash_fraction"] == "0.20"
    assert candidate["field_diff"]["research_universe_max"]["after"] == {"present": True, "value": 1}
    assert candidate["evidence_refs"] == refs and candidate["target_met"] is None
    assert ready["paper_feedback"]["realized_pnl"] is None
    assert ready["activated"] is False
    assert optimizer.create_batch(input_request) == ready
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_CANDIDATE_NOT_SELECTED"):
        optimizer.assert_candidate_activation(first["batch_id"], candidate["preset_digest"])
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_COMMAND_REUSE_CONFLICT"):
        optimizer.create_batch({**input_request, "title": "different command input"})
    directory = StrategyOptimizationDirectory(workspace=StrategyWorkspaceStore(profile, profile_lease=lease),
                                              account_id=body["account_id"])
    assert directory.status(first["batch_id"]) == ready
    assert directory.list_batches_page({"cursor": None, "limit": 10})["items"][0]["integrity_status"] == "VERIFIED"
    approved = optimizer.approve_candidate({"command_key": "person-selected", "batch_id": first["batch_id"],
                                           "preset_digest": candidate["preset_digest"]})
    assert approved["status"] == "APPROVED_PENDING_ACTIVATION" and approved["activated"] is False
    assert optimizer.assert_candidate_activation(first["batch_id"], candidate["preset_digest"]) == {
        "account_id": body["account_id"], "batch_id": first["batch_id"], "preset_digest": candidate["preset_digest"],
    }
    # Changed current binding still fails the original approval/activation guard.
    original_identity = presets.inspect_current_strategy_version
    with monkeypatch.context() as scoped:
        scoped.setattr(presets, "inspect_current_strategy_version", lambda: {
            **original_identity(), "configuration_digest": "sha256:" + "d" * 64,
        })
        with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_STRATEGY_BINDING_CHANGED"):
            optimizer.assert_candidate_activation(first["batch_id"], candidate["preset_digest"])
    # Missing model outcome is never retried after reconstructing the service.
    calls_before = len(proposals)
    def interrupted(*_args):
        proposals.append("interrupted")
        raise OSError("controlled unavailable model response")
    with monkeypatch.context() as scoped:
        scoped.setattr(optimizer, "_propose_changes", interrupted)
        blocked = optimizer.create_batch({**input_request, "command_key": "interrupted-feedback"})
    assert blocked["status"] == "BLOCKED" and blocked["candidates"] == []
    assert blocked["resume"]["allowed"] is False
    assert service().resume_batch(blocked["batch_id"])["status"] == "BLOCKED"
    assert len(proposals) == calls_before + 1
    assert len(workspace.list_executable_presets(expected_account_id=body["account_id"])) == 1
    assert app._runtime.read_ledger() == financial
    assert (profile / "paper-account-config.json").read_bytes() == config_bytes
    assert app._scheduler.status() == scheduler_before
