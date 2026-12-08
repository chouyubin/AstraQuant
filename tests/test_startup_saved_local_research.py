"""Controlled Windows startup and read-only research through the saved account."""
from copy import deepcopy
from datetime import date, datetime, time, timedelta

import pytest

from aq_next.paper_background_host import BackgroundHostPreferences
from aq_next.paper_bootstrap import _research_read_only_runner
from aq_next import paper_runtime_resources
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
from aq_next.paper_scheduler import PaperScheduler
from aq_next.persistence.ledger import PaperLedgerStore, SHANGHAI, canonical_instrument_identity
from aq_next.research import after_close_research, daily_observation

from test_account_review_schedule import (
    _Clock, _ExecutionAdapter, _NotificationAdapter, _RegistryAdapter, _launch_command, _wait_for,
)
from test_home_conversation_flow import _HttpFlow, config7_local_qwen_original_owner


@pytest.mark.parametrize("config7_local_qwen_original_owner", [False], indirect=True)
def test_desktop_prepares_saved_loopback_then_serves_clockless_reference(
    config7_local_qwen_original_owner, monkeypatch,
):
    case = config7_local_qwen_original_owner
    bootstrap = case.bootstrap
    original_configuration = bootstrap.account_configuration()
    configuration = original_configuration["configuration"]
    days = configuration["schedule"]["trading_days"]
    market_day = days[-1]
    after_close = datetime.combine(date.fromisoformat(market_day), time(17, 0), SHANGHAI)

    scheduler = PaperScheduler.open(case.profile, profile_lease=case.lease, runner=_research_read_only_runner)
    scheduler.control("controlled-startup-readonly-pause", "PAUSE")
    before_scheduler = scheduler.status()
    scheduler.close()
    ledger = PaperLedgerStore(case.profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=case.lease)
    before_ledger = ledger.snapshot()

    with monkeypatch.context() as changed:
        changed.setattr(bootstrap, "account_configuration", lambda: {"status": "UNCONFIGURED"})
        assert bootstrap.prepare_saved_local_research() == "LOCAL_RESEARCH_CONFIGURATION_REQUIRED"

    foreign = deepcopy(original_configuration)
    foreign["configuration"]["team_role_routes"][0]["primary"]["deployment"] = "USER_CONFIGURED_REMOTE"
    with monkeypatch.context() as changed:
        changed.setattr(bootstrap, "account_configuration", lambda: foreign)
        assert bootstrap.prepare_saved_local_research() == "LOCAL_RESEARCH_SAVED_LOOPBACK_REQUIRED"
    assert bootstrap.paper_application is None and case.model_server.requests == []

    def forbidden(*_args, **_kwargs):
        pytest.fail("startup preparation must not activate, qualify or infer on Paper")

    monkeypatch.setattr(bootstrap, "start_paper_application", forbidden)
    monkeypatch.setattr(bootstrap, "bind_execution_policy", forbidden)
    monkeypatch.setattr(bootstrap, "control_paper_application", forbidden)
    def ntp_timeout(**_kwargs):
        raise PaperRuntimeResourceError(
            "PAPER_TRUSTED_CLOCK_NOT_READY", "controlled startup timeout",
            clock_initialization_failure="PROBE_TIMEOUT",
        )

    monkeypatch.setattr(paper_runtime_resources, "WindowsNtpClock", ntp_timeout)
    service = BackgroundHostPreferences(
        bootstrap, _launch_command(case.profile), execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(), notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.1,
        account_review_clock=_Clock(datetime.combine(date.fromisoformat(days[0]) - timedelta(days=1),
                                                    time(12, 0), SHANGHAI)),
    )
    service.start()
    try:
        prepared = _wait_for(
            lambda: service._local_research_preparation
            if service._local_research_preparation != "LOCAL_RESEARCH_PREPARATION_PENDING" else None,
            timeout=20,
        )
        assert prepared == service.status()["local_research_preparation"] == "LOCAL_RESEARCH_PREPARED"
        app = bootstrap.paper_application
        assert app is not None and app._auto_tick is False and app._scheduler_thread is None
        assert app._require_explicit_start is True and app.spec.trusted_clock_ready is False
        assert app._config7_advisory_model_client(allow_qualified=True).model_id == case.model_id
        assert app._scheduler.status()["plan_state"] == before_scheduler["plan_state"] == "PAUSED"
        assert case.model_server.requests == []

        class LocalClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return after_close if tz is None else after_close.astimezone(tz)

        def stale():
            raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_STALE", "controlled stale trusted sample")

        monkeypatch.setattr(app, "_research_observation_clock", stale)
        monkeypatch.setattr(daily_observation, "datetime", LocalClock)
        symbol = configuration["symbols"][0]
        instrument = canonical_instrument_identity(symbol)
        bar_day = market_day

        def display(selected, *, limit, profile_root, profile_lease):
            assert canonical_instrument_identity(selected) == instrument
            assert profile_root == case.profile and profile_lease is case.lease
            return {
                "bars": [{"time": bar_day, "open": "10", "high": "11", "low": "9", "close": "10.5", "volume": 1200}],
                "data": {"retrieved_at": after_close.isoformat(), "price_basis": "RAW", "model_input_authorized": False,
                         "display_only": True, "snapshot_content_hash": "a" * 64, "provider_id": "controlled",
                         "upstream": "TENCENT", "clock_basis": "CONTROLLED_CAPTURE"},
            }

        monkeypatch.setattr(after_close_research, "read_retained_tencent_daily", display)
        http = _HttpFlow(bootstrap, bootstrap=True)
        try:
            payload = {"command_key": "controlled-saved-market-reference", "market_only": True,
                       "account_id": configuration["account_id"], "configuration_digest": configuration["digest"],
                       "instrument_id": instrument}
            status, result = http.post("research_observation_only", payload)
            assert status == 200 and result["state"] == "PARTIAL", result
            assert result["clock_basis"] == "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
            assert result["clock_fallback_reason"] == "PAPER_TRUSTED_CLOCK_STALE"
            assert result["daily_finality"] == "UNVERIFIED" and result["market_input_day"] == market_day
            assert result["model_input_authorized"] is result["execution_authority"] is result["trade_eligible"] is False
            assert result["point_in_time_qualified"] is False and result["orders_created"] == 0
            row, = result["archived_market_snapshot"]["rows"]
            assert row["fields"]["close"]["value"] == "10.5"
            assert row["source_received_at"] == after_close.isoformat()

            bar_day = (date.fromisoformat(market_day) - timedelta(days=1)).isoformat()
            assert bar_day != market_day
            status, missing = http.post("research_observation_only",
                                        {**payload, "command_key": "controlled-market-reference-wrong-day"})
            assert status == 200 and missing["state"] == "NOT_READY"
            assert missing["reason_code"] == "DAILY_OBSERVATION_RETAINED_INPUT_UNAVAILABLE"
            assert missing["source_gaps"][0]["reason_code"] == "ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE"
            assert "archived_market_snapshot" not in missing

            bar_day = market_day
            status, readiness = http.post("account_research_status", {"date": market_day})
            assert status == 200 and readiness["can_start"] is False
            assert readiness["reason_code"] == "ACCOUNT_RESEARCH_MODEL_INPUT_NOT_QUALIFIED"
            assert readiness["clock_degraded"] and readiness["market_input_day"] == market_day
            assert readiness["default_model"]["location"] == "LOCAL"
            status, manual = http.post("account_research_start", {"date": market_day})
            assert status == 200 and manual["state"] == "PARTIAL" and not manual["execution_authority"]
            assert manual["reason_code"] == "ACCOUNT_RESEARCH_MODEL_INPUT_NOT_QUALIFIED"
            assert manual["report"]["clock_basis"] == "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
            assert manual["report"]["research_only"] and manual["report"]["market_input_day"] == market_day
        finally:
            http.close()
        assert app._runtime._ledger.snapshot() == before_ledger
        assert case.model_server.requests == []
        print("CONTROLLED NTP timeout on cold startup opened selected loopback without dispatch; stale-clock reference 200/PARTIAL; wrong date NOT_READY; orders=0")
    finally:
        service.close()

@pytest.mark.parametrize("config7_local_qwen_original_owner", [False], indirect=True)
def test_saved_model_research_prepares_before_first_paper_start(config7_local_qwen_original_owner):
    case = config7_local_qwen_original_owner
    scheduler = PaperScheduler(case.profile, profile_lease=case.lease, runner=_research_read_only_runner)
    assert scheduler.status()["plan_state"] == "ACTIVE" and scheduler.status()["activation_recorded"] is False
    ledger = PaperLedgerStore(case.profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=case.lease)
    before = ledger.snapshot()

    assert case.bootstrap.prepare_saved_local_research() == "LOCAL_RESEARCH_PREPARED"
    app = case.bootstrap.paper_application
    state = app._scheduler.status()
    assert state["activation_recorded"] is False and state["plan_state"] == "ACTIVE"
    assert app._auto_tick is False and app._scheduler_thread is None
    assert app._require_explicit_start is True and before == ledger.snapshot()
    assert not before["new_enabled"] and not case.model_server.requests
