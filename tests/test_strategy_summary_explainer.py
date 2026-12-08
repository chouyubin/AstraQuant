"""Bound strategy-summary explanation uses the issued PaperApplication model client."""

from __future__ import annotations

import json
from threading import Event, Thread

import pytest

from aq_next.research.strategy_summary_explainer import (
    StrategySummaryExplainerError,
    bind_strategy_summary_explainer,
)
from test_account_review_model import _RecordingOpener, _application, _hash_if_file


def _facts(*, realized_pnl="120.00"):
    return {
        "period": {
            "start_date": "2026-10-01", "end_date": "2026-10-15",
            "date_basis": "ASIA_SHANGHAI",
        },
        "metrics": {
            "orders": {"accepted_count": 8},
            "actual_fees": {"value": "3.20", "currency": "CNY", "status": "KNOWN"},
            "realized_pnl": {"value": realized_pnl, "currency": "CNY", "status": "KNOWN"},
        },
        "position_changes": {
            "status": "TRADE_FLOW_ONLY", "opening_and_closing_holdings": "NOT_RECONSTRUCTED",
        },
        "strategy_groups": [
            {"strategy_version": "v1", "metrics": {"realized_pnl": {"value": "70.00"}}},
            {"strategy_version": "v2", "metrics": {"realized_pnl": {"value": "50.00"}}},
        ],
        "research_deviation": {
            "status": "AGGREGATE_OBSERVATION_ONLY", "causal_attribution": "NOT_PROVEN",
        },
        "return_pct": {"value": None, "status": "UNAVAILABLE"},
        "max_drawdown_pct": {"value": None, "status": "UNAVAILABLE"},
        "missing": [{"field": "daily_nav", "reason": "NO_QUALIFIED_SOURCE"}],
    }


def _model_input(*, request_id="strategy-summary-" + "a" * 32, realized_pnl="120.00"):
    return {**_facts(realized_pnl=realized_pnl), "_strategy_summary_request_id": request_id}


def test_bound_explainer_uses_shared_budget_and_keeps_financial_owners_read_only(
    tmp_path, isolated_profile_lease_factory,
):
    entered = Event()
    release = Event()
    opener = _RecordingOpener(entered=entered, release=release)
    application, profile, lease, budget, spec = _application(
        tmp_path, isolated_profile_lease_factory, opener,
    )
    try:
        binding = bind_strategy_summary_explainer(application)
        assert binding.model_explainer is not None
        assert binding.model_explainer_unavailable_reason is None
        protected = (
            "paper.sqlite3", "paper-risk.sqlite3", "strategy-workspace.sqlite3",
            "research-team-records.sqlite3", "paper-profile.json",
        )
        before = {name: _hash_if_file(profile / name) for name in protected}
        calls_before = budget.state(spec.model_grant_id).used_calls
        financial_steps = []
        application._host_recovery_pending = lambda: False
        application._ensure_host_recovery_current = lambda: (
            financial_steps.append("host_recovery") or {"validated": True}
        )
        application._prepare_host_recovery = lambda: (
            financial_steps.append("host_recovery") or {"validated": True}
        )
        application._process_pending_fills = lambda *args, **kwargs: financial_steps.append("pending_fills")
        application._ensure_risk_hub = lambda: None
        application._risk_settlement_tick = lambda **kwargs: financial_steps.append("approved_risk")
        application._risk_next_day_recheck = lambda: financial_steps.append("risk_recovery")
        application._safe15_observe_due = lambda reading: financial_steps.append("safe_risk_observation")
        outcomes = []
        errors = []

        def explain_slowly():
            try:
                outcomes.append(binding.model_explainer(_model_input()))
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=explain_slowly, name="strategy-summary-controlled-model")
        worker.start()
        assert entered.wait(5)
        assert application._account_review_model_active is False
        gate = application._intervention_gate
        observation_epoch = gate.observation_epoch()
        assert observation_epoch is not None
        with gate.automatic_run() as permit:
            assert permit is None
        with gate.team_recovery_run(
            subject_id="a" * 64, attempt_id="controlled-attempt",
            task_id="controlled-recovery", ledger_version=1,
        ) as permit:
            assert permit is None
        assert gate.has_advisory_model_call() is True
        assert gate.observation_epoch() == observation_epoch

        tick_results = []
        tick = application.tick

        def record_tick(clock):
            result = tick(clock)
            tick_results.append(result)
            return result

        application.tick = record_tick
        try:
            assert application._scheduler_iteration_body() is None
        finally:
            release.set()
        worker.join(10)
        assert not worker.is_alive()
        assert not errors
        assert application._scheduler_iteration_active == 0
        assert {"pending_fills", "host_recovery", "approved_risk", "risk_recovery",
                "safe_risk_observation"}.issubset(set(financial_steps))
        assert tick_results[0].get("status") in {"PAUSED", "SKIPPED", "NOT_READY"}
        assert tick_results[0].get("status") != "RESEARCH_DISPATCH_PENDING"
        assert len(opener.calls) == 1
        assert len(outcomes) == 1

        result = outcomes[0]

        assert set(result) == {"suggestions", "usage"}
        assert result["suggestions"] == ["账面事实已汇总；缺失数据仍需补齐。"]
        assert result["usage"]["budget_owner"] == "PaperApplication.strategy_model_client"
        assert result["usage"]["grant_id"] == spec.model_grant_id
        assert result["usage"]["provider_id"] == "APP_TEST_SERVER"
        assert result["usage"]["purpose"] == "STRATEGY_SUMMARY_ADVISORY"
        assert budget.state(spec.model_grant_id).used_calls == calls_before + 1
        assert len(opener.calls) == 1

        request, timeout = opener.calls[0]
        body = json.loads(request.data.decode("utf-8"))
        system = body["messages"][0]["content"]
        submitted = json.loads(body["messages"][1]["content"])
        assert all(label in system for label in (
            "表现原因", "判断偏差", "术语解释", "改进建议",
        ))
        assert "不得承诺盈利" in system
        assert submitted == _facts()
        assert timeout <= 2
        assert {name: _hash_if_file(profile / name) for name in protected} == before

        with application._intervention_gate.automatic_run() as permit:
            assert permit is not None
            with pytest.raises(StrategySummaryExplainerError) as busy:
                binding.model_explainer(_model_input(
                    request_id="strategy-summary-" + "b" * 32,
                ))
            assert busy.value.code == "MODEL_BUSY_RETRY"
            assert len(opener.calls) == 1
            application._intervention_gate.assert_permit(permit)

        opener.failure = OSError("controlled provider detail must not escape")
        with pytest.raises(StrategySummaryExplainerError) as failed:
            binding.model_explainer(_model_input(
                request_id="strategy-summary-" + "c" * 32,
                realized_pnl="121.00",
            ))
        assert failed.value.code == "MODEL_EXPLANATION_UNAVAILABLE"
        assert "controlled provider detail" not in str(failed.value)
        assert len(opener.calls) == 2
        assert {name: _hash_if_file(profile / name) for name in protected} == before
    finally:
        release.set()
        application.close()


def test_callback_bounds_facts_and_redacts_secret_fields(tmp_path, isolated_profile_lease_factory):
    opener = _RecordingOpener()
    application, _profile, _lease, _budget, _specification = _application(
        tmp_path, isolated_profile_lease_factory, opener,
    )
    try:
        callback = bind_strategy_summary_explainer(application).model_explainer
        assert callback is not None

        sanitized = _model_input()
        sanitized["metrics"] = {
            **sanitized["metrics"], "api_key": "do-not-send-this-value",
        }
        result = callback(sanitized)
        assert result["usage"]["purpose"] == "STRATEGY_SUMMARY_ADVISORY"
        submitted = json.loads(json.loads(opener.calls[0][0].data.decode("utf-8"))["messages"][1]["content"])
        assert "api_key" not in submitted["metrics"]
        assert "do-not-send-this-value" not in json.dumps(submitted)

        oversized = _model_input(realized_pnl="x" * 40_000)
        calls = len(opener.calls)
        with pytest.raises(StrategySummaryExplainerError) as limited:
            callback(oversized)
        assert limited.value.code == "STRATEGY_SUMMARY_MODEL_FACTS_LIMIT"
        assert len(opener.calls) == calls
    finally:
        application.close()

