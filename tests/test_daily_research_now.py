"""CONTROLLED original CONFIG/7 daily research-now trading-window checks.

The original daily host opens with auto_tick=False: no background pump, no
model call, no source qualification and no production readiness claim. Only
the App's own research-now wake entry and its original risk gate, calendar
and daily target/window owners are exercised.
"""
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace

import pytest

import aq_next.data.paper_market_data as market_data_module
import aq_next.paper_application as application_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_daily_account_config import request as daily_configuration
from test_paper_account_config_v4 import _controlled_model_binding
from test_paper_start_application import _assembled_profile, _ready_resource_factory
import _lease_support


DAILY_CLOCK_VALUE = "2026-11-04T16:00:00+08:00"
INCLUDES_TARGET_OPEN = {"start": "09:30", "end": "15:00"}
EXCLUDES_TARGET_OPEN = {"start": "10:00", "end": "11:00"}


class ControlledDailyClock:
    """CONTROLLED bounded clock owner; never a Windows NTP or network sample."""

    provider_id = "CONTROLLED_DAILY_WAKE_CLOCK"
    value = DAILY_CLOCK_VALUE

    def __init__(self, **_kwargs):
        pass

    def __call__(self):
        instant = datetime.fromisoformat(self.value)
        return ClockReading(instant, instant, self.provider_id)

    commit_reading = __call__

    def status(self):
        return {"trusted": True, "provider": self.provider_id}


@pytest.fixture(autouse=True)
def _original_host_without_background_pump(monkeypatch):
    original = application_module.open_assembled_paper_application

    def controlled_open(**kwargs):
        # The original factory's supported controlled mode; the real desktop
        # bootstrap still supplies auto_tick=True in production.
        return original(**{**kwargs, "auto_tick": False})

    monkeypatch.setattr(application_module, "open_assembled_paper_application", controlled_open)


def _forbidden(*_args, **_kwargs):
    raise AssertionError("CONTROLLED daily wake must not construct or probe a provider or model")


def _save_trading_window(app, window):
    hub = app._ensure_risk_hub()
    view = hub["risk_store"].read(app.spec.account_id)
    hub["risk_store"].save(
        app.spec.account_id,
        view["risk_policy_version"],
        {"rules": {"trading_window": dict(window)}},
        confirmation="USER_INTENT",
    )
    saved = hub["risk_store"].read(app.spec.account_id)
    assert saved["policy"]["rules"]["trading_window"] == dict(window)


def _assert_no_dispatch(app):
    assert app._scheduler.status()["last_task"] is None
    assert not app._scheduler_wake.is_set()
    assert app._runtime._ledger.snapshot()["orders"] == {}


@pytest.fixture
def daily_host(tmp_path, monkeypatch):
    monkeypatch.setattr(resources_module, "WindowsNtpClock", ControlledDailyClock)
    monkeypatch.setattr(application_module, "WindowsNtpClock", ControlledDailyClock)
    monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_a, **_k: (_forbidden,))
    monkeypatch.setattr(resources_module, "_verify_model_inference", _forbidden)
    monkeypatch.setattr(resources_module.ObservedPaperMarketData, "probe", _forbidden)
    monkeypatch.setattr(market_data_module.EfinanceAshareProvider, "__init__", _forbidden)
    monkeypatch.setattr(market_data_module.AkshareAshareProvider, "__init__", _forbidden)

    catalog = AccountCatalog(tmp_path / "daily-wake-catalog")
    created = catalog.create_account(
        name="CONTROLLED daily wake", initial_cash="100000.00",
        command_key="daily-wake-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        route, _config = _controlled_model_binding(profile, profile_lease=lease)
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        save_account_configuration(
            profile, profile_lease=lease, command_key="daily-wake-save",
            configuration=daily_configuration(created["account_id"], routes=routes),
        )
        assemble_account_siblings(profile, lease, command_key="daily-wake-assemble")
        bootstrap = create_bootstrap_application(profile, lease)
        opened = bootstrap.open_paper_application(command_key="daily-wake-open")
        assert opened["status"] == "NOT_READY"
        assert bootstrap.bind_execution_policy(command_key="daily-wake-bind")["status"] == "BOUND"
        app = bootstrap.paper_application
        assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert app._auto_tick is False
        schedule = app._scheduler.status()
        assert schedule["plan_state"] == "ACTIVE" and schedule["process_state"] == "RUNNING"
        clock = bootstrap._paper_resources.ledger_clock
        assert clock is app._runtime._ledger.clock and type(clock) is ControlledDailyClock
        # The original observation-clock owner itself accepts this CONTROLLED
        # sample; no qualification result or readiness flag is mocked here.
        assert app._research_observation_clock().trusted is True
        app._scheduler_wake.clear()
        yield SimpleNamespace(bootstrap=bootstrap, app=app, clock=clock)
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


@pytest.fixture
def minute_host(tmp_path):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    factory = _ready_resource_factory()

    def controlled_factory(path, configuration, *, profile_lease):
        result = factory(path, configuration, profile_lease=profile_lease)
        result.ledger_clock.value = "2026-09-15T09:59:00+08:00"
        return result

    bootstrap = create_bootstrap_application(profile, lease, resource_factory=controlled_factory)
    try:
        bootstrap.open_paper_application(command_key="minute-wake-open")
        app = bootstrap.paper_application
        assert app._auto_tick is False
        assert app.spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
        app._scheduler_wake.clear()
        yield SimpleNamespace(bootstrap=bootstrap, app=app, clock=app._runtime._ledger.clock)
    finally:
        bootstrap.close()
        lease.close()


def test_daily_1600_wake_checks_target_open_then_original_readiness(daily_host):
    """A 16:00 daily wake passes only on the D+1 09:30 target open."""
    app = daily_host.app
    _save_trading_window(app, INCLUDES_TARGET_OPEN)
    with pytest.raises(PaperApplicationError) as error:
        app.request_research_now(command_key="CONTROLLED-DAILY-1600-WAKE")
    # The actual 16:00 clock is outside 09:30..15:00, but the original
    # calendar's earliest D+1 opening is inside it, so the wake reaches the
    # next original readiness gate and correctly stays NOT_READY there.
    assert error.value.code == "PAPER_APPLICATION_NOT_READY"
    assert app.status()["status"] == "NOT_READY"
    _assert_no_dispatch(app)


def test_daily_wake_refuses_window_excluding_target_open(daily_host):
    app = daily_host.app
    _save_trading_window(app, EXCLUDES_TARGET_OPEN)
    with pytest.raises(PaperApplicationError) as error:
        app.request_research_now(command_key="CONTROLLED-DAILY-EXCLUDING-WAKE")
    assert error.value.code == "TRADING_WINDOW_CLOSED"
    _assert_no_dispatch(app)


def test_minute_wake_still_checks_the_actual_clock(minute_host):
    app = minute_host.app
    _save_trading_window(app, INCLUDES_TARGET_OPEN)
    minute_host.clock.value = "2026-09-15T16:00:00+08:00"
    with pytest.raises(PaperApplicationError) as error:
        app.request_research_now(command_key="CONTROLLED-MINUTE-1600-WAKE")
    assert error.value.code == "TRADING_WINDOW_CLOSED"
    _assert_no_dispatch(app)
