"""Narrow CONFIG/7 routing checks with controlled Data and MODEL owners."""
from contextlib import nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace as Obj

import pytest
from aq_next.paper_application import PaperApplicationError
from aq_next.research import daily_observation as observation


def test_account_pool_rights_and_observation_handoff(monkeypatch):
    now = datetime(2026, 11, 27, 7, tzinfo=timezone.utc)
    local = Obj(provider_id="AKSHARE", assert_current=lambda: None)
    checked, calls, acquisition_modes = [], [], []
    allowed = [False]
    def acquire(**request):
        request["assert_current"]()
        calls.append(request["instrument_ids"])
        acquisition_modes.append(request.get("research_only", False))
        if not allowed[0]:
            return {"status": "NOT_READY", "reason_code": "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"}
        return {"status": "SAVED", "snapshot_content_hash": "a"*64, "snapshot_id": "controlled",
                "knowledge_cutoff": now.isoformat(), "market_input_day": "2026-11-27",
                "limitations": []}
    def collect(**request):
        assert request["instrument_ids"] == ("CN.SZ.002023",)
        assert request["required_uses"] == ("LOCAL_MODEL_INPUT",)
        assert request["snapshot_ids"] == {"a"*64: "controlled"}
        def revalidate(refs, *, entries):
            assert [row["evidence_ref"] for row in entries] == list(refs) == ["controlled-market"]
            checked.append(refs)
        return {"entries": [{"kind":"MARKET","status":"AVAILABLE","evidence_ref":"controlled-market"}],
                "source_summary": {}, "assert_model_input_current": revalidate}
    def run(**request):
        request["assert_current"]()
        entries = request["source_bundle"]["entries"]
        assert entries[-1]["status"] == "NOT_QUALIFIED"
        assert entries[-1]["kind"] == "NEWS_ANNOUNCEMENT"
        return {"state":"COMPLETED", "role_views":[], "orders_created":0, "trade_eligible":False}
    monkeypatch.setattr(observation, "collect_saved_analysis_sources", collect)
    monkeypatch.setattr(observation, "run_limited_analysis", run)
    clock = Obj(lower=now, validated=lambda _: None)
    resources=Obj(refresh_analysis_snapshot=acquire, analysis_provider_factories=(local,), snapshot_store=object(),
                  snapshot_model_input_registry=object(), research_team_runner_factory=Obj(record_store=object()),
                  analysis_only_dispatcher=lambda **_: nullcontext(object()))
    app=Obj(_spec=Obj(account_id="test", symbols=("002023.SZ","601899.SH","603992.SH"),
                      exclude_symbols=(), model_provider_id="llama-cpp", data_binding_id="AKSHARE",
                      schedule=Obj(max_clock_uncertainty_seconds=1), account_configuration_digest="digest"),
            _profile_lease=Obj(assert_owner=lambda:None), _runtime_qualification_resources=resources,
            _runtime=Obj(_assert_emergency_stop_clear=lambda:None,
                         _ledger=Obj(snapshot=lambda:{"account_id":"test","version":4,"cash":"100000.00"})),
            _scheduler=Obj(status=lambda:{"plan_state":"PAUSED"}), _closed=False, _closing=False, _auto_tick=False,
            _intervention_gate=Obj(observation_epoch=lambda:2,observation_is_current=lambda v:v==2),
            _research_observation_clock=lambda:clock, _config7_team_recovery_clock=lambda:clock)
    with pytest.raises(PaperApplicationError, match="OUTSIDE_ACCOUNT_POOL"):
        observation.observe_daily_account(app, "key", "600000.SH")
    assert calls == []
    assert observation.observe_daily_account(app, "key", "002023.SZ")["reason_code"] == "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
    assert checked == []
    allowed[0] = True
    result=observation.observe_daily_account(app, "other-key", "002023.SZ")
    assert result["symbols"] == ["CN.SZ.002023"] and result["orders_created"] == 0
    assert len(checked) == 3

    app._spec.model_provider_id = "not-local"
    refreshed = observation.observe_daily_account(app, "refresh-only", "002023.SZ", refresh_only=True)
    assert (refreshed["state"], refreshed["snapshot_id"], refreshed["model_input_authorized"]) == (
        "DATA_REFRESHED", "controlled", False,
    )
    assert refreshed["role_views"] == [] and refreshed["trade_eligible"] is False
    assert acquisition_modes == [False, False, True]
    assert len(checked) == 3  # the same MODEL preflight and runner were not called
    before = app._runtime._ledger.snapshot()
    allowed[0] = False
    refused = observation.observe_daily_account(app, "collect-denied", "002023.SZ", collect_only=True)
    assert refused["reason_code"] == "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
    assert refused["state"] == "NOT_READY" and "snapshot_id" not in refused
    allowed[0] = True
    collected = observation.observe_daily_account(app, "collect-only", "002023.SZ", collect_only=True)
    assert collected["state"] == "DATA_REFRESHED" and collected["snapshot_id"] == "controlled"
    assert collected["model_input_authorized"] is False and collected["role_views"] == []
    assert collected["orders_created"] == 0 and collected["trade_eligible"] is False
    assert app._runtime._ledger.snapshot() == before and app._scheduler.status()["plan_state"] == "PAUSED"
    assert len(checked) == 3

    app._spec.model_provider_id = "llama-cpp"
    denied = []
    def prepare(**request):
        request["assert_current"]()
        denied.append(True)
        return "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
    resources.prepare_paused_market_only_sources = prepare
    refused = observation.observe_daily_account(app, "market-rights", "002023.SZ", market_only=True)
    assert refused["state"] == "NOT_READY" and refused["strategy_version"] == "market-only@1"
    assert refused["reason_code"] == "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
    assert refused["announcement_influence"] is False and refused["orders_created"] == 0
    app._scheduler.status = lambda: {"plan_state": "STOPPED"}
    with pytest.raises(PaperApplicationError, match="DAILY_OBSERVATION_REQUIRES_SAME_PAUSED_ACCOUNT"):
        observation.observe_daily_account(app, "market-stopped", "002023.SZ", market_only=True)
    assert denied == [True] and app._runtime._ledger.snapshot() == before
    app._scheduler.status = lambda: {"plan_state": "PAUSED"}

    def missing_current_bar(**request):
        assert request["align_personal_news"] is False
        request["assert_current"]()
        return {"status": "NOT_READY", "reason_code": "DAILY_OPEN_RAW_BAR_UNAVAILABLE",
                "archived_market_snapshot": {"snapshot_id": "controlled", "required_market_input_day": "2026-11-27"}}

    resources.prepare_paused_market_only_sources = lambda **_: None
    resources.refresh_daily_snapshot = missing_current_bar
    archived = observation.observe_daily_account(app, "market-current-bar", "002023.SZ", market_only=True)
    assert archived["reason_code"] == "DAILY_OPEN_RAW_BAR_UNAVAILABLE"
    assert archived["archived_market_snapshot"]["required_market_input_day"] == "2026-11-27"
    assert archived["state"] == "NOT_READY" and archived["role_views"] == []
    assert archived["orders_created"] == 0 and len(checked) == 3

    app._runtime._ledger.snapshot = lambda: {"account_id": "other"}
    with pytest.raises(PaperApplicationError, match="DAILY_OBSERVATION_ACCOUNT_MISMATCH"):
        observation.observe_daily_account(app, "wrong-account", refresh_only=True)
    with pytest.raises(PaperApplicationError, match="DAILY_OBSERVATION_ACCOUNT_MISMATCH"):
        observation.observe_daily_account(app, "wrong-account-collect", "002023.SZ", collect_only=True)
    app._scheduler.status = lambda: {"plan_state": "ACTIVE"}
    with pytest.raises(PaperApplicationError, match="DAILY_OBSERVATION_REQUIRES_SAME_PAUSED_ACCOUNT"):
        observation.observe_daily_account(app, "wrong-plan", refresh_only=True)
    with pytest.raises(PaperApplicationError, match="DAILY_OBSERVATION_REQUIRES_SAME_PAUSED_ACCOUNT"):
        observation.observe_daily_account(app, "wrong-plan-collect", "002023.SZ", collect_only=True)
    assert acquisition_modes == [False, False, True, False, False]
