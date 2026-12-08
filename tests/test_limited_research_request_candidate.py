"""Local candidate projection; original owners with explicit controlled facts."""
from dataclasses import replace

from aq_next.paper_application import PaperApplication, PaperApplicationError
from test_limited_research_now import manual
from test_paper_source_refresh_worker import source_app


def test_original_status_adds_candidate_outside_app_lock_without_dispatch(manual, monkeypatch):
    app = manual.app
    monkeypatch.setattr(app, "_runtime_qualification_status", lambda: {
        "state": "NOT_READY", "reason_codes": ["PAPER_TEAM_CAPACITY_NOT_QUALIFIED"],
    })
    calls = []
    original = app._limited_analysis_request_allowed
    def observe(state):
        assert not app._lock._is_owned(), "candidate must not extend status's App lock"
        calls.append("local-candidate")
        return original(state)
    monkeypatch.setattr(app, "_limited_analysis_request_allowed", observe)
    def forbidden(**_):
        raise AssertionError("status must not enter model or observation clock")
    manual.resources.analysis_only_dispatcher = forbidden
    monkeypatch.setattr(app, "_research_observation_clock", forbidden)
    before = app._runtime._ledger.snapshot()
    state = PaperApplication.status(app)
    result = state["research_team"]["limited_analysis_request"]
    assert result == {
        "schema": "AQN-LIMITED-ANALYSIS-REQUEST-CANDIDATE/1",
        "account_id": app.spec.account_id, "configuration_digest": app.spec.account_configuration_digest,
        "status": "CANDIDATE", "candidate": True,
        "requires_recheck": True, "trade_eligible": False, "orders_created": 0,
    }
    assert calls == ["local-candidate"] and not app._scheduler_wake.is_set()
    assert app._runtime._ledger.snapshot() == before
    assert app._scheduler.status()["last_task"] is None


def test_candidate_reports_inflight_and_refuses_stop_unknown_or_missing_worker(manual, monkeypatch):
    app = manual.app
    state = app.status()
    app._limited_analysis_running = True
    result = app._limited_analysis_request_candidate(state)
    assert result["status"] == "IN_PROGRESS" and result["candidate"] is False
    app._limited_analysis_running = False
    manual.reasons.append("UNRECOGNIZED_FAILURE")
    assert app._limited_analysis_request_candidate(state)["status"] == "UNAVAILABLE"
    manual.reasons.pop()
    def stopped():
        raise PaperApplicationError("PAPER_EMERGENCY_STOP_ACTIVE")
    with monkeypatch.context() as patch:
        patch.setattr(app._runtime, "_assert_emergency_stop_clear", stopped)
        assert app._limited_analysis_request_candidate(state)["candidate"] is False
    with monkeypatch.context() as patch:
        patch.setattr(app, "_auto_tick", False)
        assert app._limited_analysis_request_candidate(state)["candidate"] is False
    app._scheduler.control("candidate-pause", "PAUSE")
    assert app._limited_analysis_request_candidate(state)["candidate"] is False
    assert not app._scheduler_wake.is_set()


def test_candidate_discards_projection_after_account_or_configuration_changes(manual, monkeypatch):
    app = manual.app
    state = app.status()
    expected = (app.spec.account_id, app.spec.account_configuration_digest,
                app._runtime, app._scheduler, app._profile_lease, app._runtime_qualification_resources)
    app._spec = replace(app._spec, account_configuration_digest="b" * 64)
    assert app._limited_analysis_request_candidate(state, expected_context=expected)["candidate"] is False
    app._spec = replace(app._spec, account_configuration_digest=expected[1])
    original = app._limited_analysis_request_allowed
    def concurrent_change(value):
        allowed = original(value)
        app._spec = replace(app._spec, account_id="different-current-account")
        return allowed
    monkeypatch.setattr(app, "_limited_analysis_request_allowed", concurrent_change)
    result = app._limited_analysis_request_candidate(state, expected_context=expected)
    assert result["status"] == "UNAVAILABLE" and result["candidate"] is False
    assert result["account_id"] == expected[0]  # Never relabel old facts as the new account.
    assert not app._scheduler_wake.is_set()
