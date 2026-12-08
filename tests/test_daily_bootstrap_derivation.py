"""Focused daily Bootstrap CONFIG/7 derivation checks; no network or writes."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

import aq_next.paper_account_config as cfg
from aq_next.data.eastmoney_catalog import EastmoneyAshareDirectoryProvider
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.trading_calendar import (
    GRADE_SOURCE_VERIFIED,
    SHANGHAI,
    build_calendar,
)
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore
from aq_next.research.team_binding import MODEL_ROLE_IDS


def _save_model(profile, lease) -> None:
    LLMSettingsStore(profile, profile_lease=lease).save({
        "provider_type": "openai-compatible",
        "base_url": "https://api.example.invalid/v1",
        "quick_model": "quick-model",
        "deep_model": "deep-model",
        "deployment": "USER_CONFIGURED_REMOTE",
        "enabled": True,
        "display_name": "Controlled daily fixture",
        "api_key": "sk-test-not-a-real-credential",
    })


@contextmanager
def _environment(
    tmp_path,
    *,
    model=True,
    source=True,
    calendar_factory=None,
    catalog_factory=None,
):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    application = None
    try:
        application = create_bootstrap_application(
            profile,
            lease,
            calendar_producer_factory=calendar_factory,
            catalog_provider_factory=catalog_factory,
        )
        workbench = bootstrap_workbench_for(application)
        workbench.execute(
            "initialize_account",
            {"command_key": "daily-bootstrap-init", "initial_cash": "100000.00"},
        )
        if model:
            _save_model(profile, lease)
        if source:
            DataSourceSettings(profile, profile_lease=lease).save(
                {"provider_id": "EFINANCE", "timeout": 7},
            )
        yield application, workbench, lease
    finally:
        try:
            if application is not None:
                application.close()
        finally:
            lease.close()


def _human(**overrides):
    value = {
        "data_binding_id": "EFINANCE",
        "model_name": "quick-model",
        "symbols": ["600000.SH"],
        "trading_days": ["2026-11-03", "2026-11-04"],
        "max_cash_fraction": "0.20",
        "max_position_lots": 2,
        "minimum_listing_calendar_months": 12,
    }
    value.update(overrides)
    return value


def _assert_unconfigured(application) -> None:
    assert application.account_configuration()["status"] == "UNCONFIGURED"


def test_daily_derive_uses_default_schedule_saved_source_and_current_routes(tmp_path):
    with _environment(tmp_path) as (application, workbench, _lease):
        minimal = _human()
        original = deepcopy(minimal)
        receipt = workbench.execute(
            "derive_daily_account_configuration", {"minimal": minimal},
        )

        assert set(receipt) == {"status", "configuration", "calendar_provenance"}
        assert receipt["status"] == "DERIVED"
        configuration = receipt["configuration"]
        assert minimal == original
        assert configuration["strategy_version"] == "paper-default@1"
        assert configuration["model_name"] == "quick-model"
        assert configuration["model_provider_id"] == (
            "USER_CONFIGURED_OPENAI_COMPATIBLE"
        )
        assert configuration["data_binding_id"] == "EFINANCE"
        assert configuration["daily_bar_source_provider_contract_ids"] == [
            EFINANCE_PROVIDER_ID,
        ]
        assert configuration["research_team_role_spec_version"] == (
            "research-team-roles@2"
        )
        assert len(configuration["team_role_routes"]) == 5
        assert [
            route["role_id"] for route in configuration["team_role_routes"]
        ] == list(MODEL_ROLE_IDS)
        assert receipt["calendar_provenance"] == {"trading_days": "USER_DECLARED"}
        assert not {
            "minute_bar_source_provider_contract_ids",
            "execution_bundle",
            "phase_execution_binding",
        } & set(configuration)

        normalized = cfg._normalize_request(
            configuration,
            account_id=configuration["model_account_id"],
            initial_cash="100000.00",
        )
        body = cfg._build_body(
            command_key="daily-bootstrap-body", request=normalized,
        )
        assert body["schema"] == cfg.SCHEMA_V7
        assert body["schedule"]["run_times"] == ["16:00:00"]
        assert body["schedule"]["max_lateness_seconds"] == 60
        assert body["schedule"]["max_clock_uncertainty_seconds"] == 1
        _assert_unconfigured(application)


def test_new_market_paper_root_uses_its_own_task_and_qualification(tmp_path, monkeypatch):
    import socket

    import aq_next.paper_runtime_resources as resources
    from aq_next.research.limited_analysis import MARKET_ONLY_STRATEGY
    from aq_next.research.team_binding import MARKET_PAPER_STRATEGY
    from test_daily_scope_task import _due_tick, _request

    def unavailable_clock(**_kwargs):
        raise resources.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    def forbid_connection(*_args, **_kwargs):
        pytest.fail("Network access in controlled market-paper root test")

    monkeypatch.setattr(resources, "WindowsNtpClock", unavailable_clock)
    monkeypatch.setattr(socket.socket, "connect", forbid_connection)
    with _environment(tmp_path) as (application, workbench, lease):
        DataSourceSettings(application.profile_dir, profile_lease=lease).save({
            "provider_id": "AKSHARE",
            "timeout": 7,
            "research_policy_mode": "PERSONAL_LOCAL_RESEARCH",
        })
        def derive(**choices):
            return workbench.execute(
                "derive_daily_account_configuration",
                {"minimal": _human(data_binding_id="AKSHARE", symbols=["002023.SZ"], **choices)},
            )["configuration"]

        default = derive()
        assert default["strategy_version"] == "paper-default@1"
        with pytest.raises(BootstrapApplicationError) as observation:
            derive(strategy_version=MARKET_ONLY_STRATEGY)
        assert observation.value.code == "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID"

        selected = derive(strategy_version=MARKET_PAPER_STRATEGY)
        assert selected["strategy_version"] == MARKET_PAPER_STRATEGY
        saved = workbench.execute("configure_account", {
            "command_key": "market-root-save", "configuration": selected,
        })
        assert saved["status"] == "CONFIGURED"
        with pytest.raises(BootstrapApplicationError) as prior_root:
            workbench.execute("configure_account", {
                "command_key": "market-root-replace", "configuration": default,
            })
        assert prior_root.value.code == "ACCOUNT_ALREADY_CONFIGURED"
        persisted = application.account_configuration()["configuration"]
        assert persisted["strategy_version"] == MARKET_PAPER_STRATEGY
        workbench.execute("assemble_account", {"command_key": "market-root-assemble"})
        workbench.execute("open_paper_application", {"command_key": "market-root-open"})

        paper = application.paper_application
        assert paper.spec.strategy_version == MARKET_PAPER_STRATEGY
        assert paper.spec.account_configuration_digest == persisted["digest"]
        assert paper._research_thread is paper._scheduler_thread is None
        assert paper._runtime._ledger.snapshot()["new_enabled"] is False

        scheduler = paper._scheduler
        task_key = _due_tick(scheduler)
        task = _request(scheduler, task_key)
        context = paper._resolve_daily_scope_task_context(task)
        assert context.task_key == task_key
        assert context.root_configuration_digest == persisted["digest"]
        assert context.scope.symbols == ("002023.SZ",)

        prepared = workbench.execute("prepare_paper_application", {
            "command_key": "market-root-prepare",
        })
        assert prepared["steps"]["scheduler"]["status"] == "PAUSED"
        result = workbench.execute("qualify_model_inference", {
            "command_key": "market-root-qualify",
        })
        assert result["state"] == "NOT_READY"
        assert result["reason_codes"][0] == "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
        assert result["attempted_role_ids"] == []
        assert paper._runtime_qualified_capability is None
        ledger = paper._runtime._ledger.snapshot()
        assert ledger["new_enabled"] is False
        assert not ledger["orders"]
        outcome = scheduler.status()["last_task"]
        print({
            "task_key": task_key,
            "task_status": outcome["status"],
            "qualification": result["reason_codes"][0],
            "attempted_roles": len(result["attempted_role_ids"]),
            "orders": len(ledger["orders"]),
        })


def test_explicit_daily_stock_pool_is_the_only_scope_saved(tmp_path):
    with _environment(tmp_path) as (application, workbench, _lease):
        symbols = ["002023.SZ", "601899.SH"]
        receipt = workbench.execute(
            "derive_daily_account_configuration", {"minimal": _human(symbols=symbols)},
        )
        configuration = receipt["configuration"]
        assert set(configuration["symbols"]) == set(symbols)
        assert configuration.get("universe_mode") != "ALL_MARKET"
        _assert_unconfigured(application)
        workbench.execute("configure_account", {
            "configuration": configuration, "command_key": "daily-explicit-pool",
        })
        bound = application.account_configuration()["configuration"]
        assert set(bound["symbols"]) == set(symbols)
        assert bound.get("universe_mode") != "ALL_MARKET"


def test_daily_derive_preserves_an_explicit_supported_schedule_override(tmp_path):
    with _environment(tmp_path) as (_application, workbench, _lease):
        minimal = _human(schedule={
            "run_times": ["16:15:00"],
            "window_start": "15:05:00",
            "window_end": "17:00:00",
            "freeze_time": "17:00:00",
        })
        receipt = workbench.execute(
            "derive_daily_account_configuration", {"minimal": minimal},
        )
        schedule = receipt["configuration"]["schedule"]
        assert schedule["run_times"] == ["16:15:00"]
        assert schedule["window_start"] == "15:05:00"
        assert schedule["window_end"] == "17:00:00"
        assert schedule["freeze_time"] == "17:00:00"


def test_daily_derive_rejects_a_command_key_envelope(tmp_path):
    with _environment(tmp_path) as (_application, workbench, _lease):
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_daily_account_configuration",
                {"minimal": _human(), "command_key": "not-allowed"},
            )
        assert failure.value.code == "ACCOUNT_CONFIGURATION_REQUEST_INVALID"

@pytest.mark.parametrize("mode", ["missing", "unsaved"])
def test_daily_derive_requires_an_explicit_saved_source(tmp_path, mode):
    with _environment(tmp_path, source=mode != "unsaved") as (
        _application, workbench, _lease,
    ):
        minimal = _human()
        if mode == "missing":
            minimal.pop("data_binding_id")
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_daily_account_configuration", {"minimal": minimal},
            )
        expected = (
            "ACCOUNT_CONFIG_DAILY_SOURCE_INVALID"
            if mode == "missing"
            else "CONFIGURED_DAILY_PAPER_BINDING_MISSING"
        )
        assert failure.value.code == expected


def test_daily_derive_requires_a_current_model_route(tmp_path):
    with _environment(tmp_path, model=False) as (
        _application, workbench, _lease,
    ):
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_daily_account_configuration",
                {"minimal": _human()},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("strategy_version", "browser-strategy@1"),
        ("model_provider_id", "browser-provider"),
        ("team_role_routes", []),
        ("research_team_role_spec_version", "research-team-roles@1"),
        ("daily_bar_source_provider_contract_ids", []),
        ("daily_execution_bundle", {}),
        ("policy_digest", "a" * 64),
        ("catalog_binding", {}),
        ("clock_binding_id", "browser-clock"),
        ("execution_bundle", {}),
    ],
)
def test_daily_derive_rejects_browser_engineering_identities(
    tmp_path, key, value,
):
    with _environment(tmp_path) as (_application, workbench, _lease):
        minimal = _human()
        minimal[key] = value
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_daily_account_configuration", {"minimal": minimal},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID"


def _directory_factory(fetch_calls, factory_calls):
    stale_epoch = int(datetime(2026, 11, 1, tzinfo=timezone.utc).timestamp())

    def fetch_page(params):
        fetch_calls.append(int(params["pn"]))
        return {
            "data": {
                "total": 1,
                "diff": [{
                    "f12": "000001",
                    "f13": 0,
                    "f14": "Fixture 000001",
                    "f2": "10.25",
                    "f6": "1000",
                    "f124": stale_epoch,
                }],
            },
        }

    def factory(**_kwargs):
        factory_calls.append(True)
        return EastmoneyAshareDirectoryProvider(
            fetch_page=fetch_page,
            clock=lambda: datetime(2026, 11, 1, 5, tzinfo=timezone.utc),
            page_size=100,
            max_symbols=10_000,
            monotonic=lambda: 100.0,
        )

    return factory


def test_daily_derive_resolves_all_market_directory_once(tmp_path):
    fetch_calls = []
    factory_calls = []
    with _environment(
        tmp_path,
        catalog_factory=_directory_factory(fetch_calls, factory_calls),
    ) as (_application, workbench, _lease):
        minimal = _human()
        minimal.pop("symbols")
        minimal.update({
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
        })
        original = deepcopy(minimal)
        receipt = workbench.execute(
            "derive_daily_account_configuration", {"minimal": minimal},
        )
        configuration = receipt["configuration"]

        assert minimal == original
        assert factory_calls == [True]
        assert fetch_calls == [1]
        assert configuration["symbols"] == ["000001.SZ"]
        assert configuration["catalog_binding"]["provider_id"] == (
            "EASTMONEY_SH_SZ_A_DIRECTORY"
        )
        assert configuration["strategy_version"] == "paper-default@1"
        assert configuration["model_provider_id"] == (
            "USER_CONFIGURED_OPENAI_COMPATIBLE"
        )
        assert configuration["schedule"]["run_times"] == ["16:00:00"]


def _controlled_calendar():
    now = datetime.now(timezone.utc).astimezone(SHANGHAI)
    first = now.date() - timedelta(days=14)
    last = now.date() + timedelta(days=70)
    days = []
    day = first
    while day <= last:
        if day.weekday() < 5:
            days.append(day.isoformat())
        day += timedelta(days=1)
    upcoming = tuple(
        day for day in days if day >= now.date().isoformat()
    )[:20]
    calendar = build_calendar(
        days=days,
        market="CN_A",
        calendar_id="CONTROLLED-DAILY-CALENDAR",
        source="CONTROLLED_TEST_CALENDAR",
        source_grade=GRADE_SOURCE_VERIFIED,
        acquired_at=now.isoformat(timespec="seconds"),
    )
    return calendar, upcoming


class _CalendarProducer:
    def __init__(self, _profile, *, profile_lease, directory_provider=None):
        self._profile_lease = profile_lease

    def upcoming(self, *, as_of, horizon):
        assert horizon == 20
        return _controlled_calendar()


def test_daily_derive_adds_latest_complete_reference_day(tmp_path):
    with _environment(tmp_path, calendar_factory=_CalendarProducer) as (
        _application, workbench, _lease,
    ):
        minimal = _human()
        minimal.pop("trading_days")
        receipt = workbench.execute(
            "derive_daily_account_configuration", {"minimal": minimal},
        )
        configuration = receipt["configuration"]
        provenance = receipt["calendar_provenance"]
        days = tuple(configuration["schedule"]["trading_days"])

        assert provenance["trading_days"] == GRADE_SOURCE_VERIFIED
        assert provenance["source"] == "CONTROLLED_TEST_CALENDAR"
        assert provenance["first_day"] == days[0]
        assert provenance["day_count"] == len(days)
        assert tuple(sorted(set(days))) == days
        assert len(days) >= 20