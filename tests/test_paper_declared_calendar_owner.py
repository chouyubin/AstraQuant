"""A caller-declared CONFIG/7 calendar opens against the source-verified owner.

The derived account configuration of a profile whose trading days are declared
by the caller carries ``PAPER-DEFAULT-CALENDAR`` because the repository has no
exchange calendar and a caller-supplied projection must not claim an exchange
identity.  The calendar *owner* is still the source-verified CN producer, so the
two identities legitimately differ; every other identity field stays strict.

No network, no provider call, no user profile.
"""
from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

import aq_next.paper_runtime_resources as resources_module
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.trading_calendar import (
    SOURCE_AKSHARE_SINA,
    TradingCalendarProducer,
)
from aq_next.paper_account_config import _DERIVED_CALENDAR_ID
from aq_next.paper_application import (
    PaperApplicationError,
    _validate_calendar_source_owner,
)
from aq_next.paper_bootstrap import (
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_profile import calendar_binding_digest
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore

DECLARED_DAYS = ("2026-11-03", "2026-11-04")
OWNER_CALENDAR_ID = "CN-EXCHANGE-SSE"


def _save_model(profile, lease) -> None:
    LLMSettingsStore(profile, profile_lease=lease).save({
        "provider_type": "openai-compatible",
        "base_url": "https://api.example.invalid/v1",
        "quick_model": "quick-model",
        "deep_model": "deep-model",
        "deployment": "USER_CONFIGURED_REMOTE",
        "enabled": True,
        "display_name": "Declared calendar fixture",
        "api_key": "sk-test-not-a-real-credential",
    })


def _minimal(**overrides):
    value = {
        "data_binding_id": "EFINANCE",
        "model_name": "quick-model",
        "symbols": ["600000.SH"],
        "trading_days": list(DECLARED_DAYS),
        "max_cash_fraction": "0.20",
        "max_position_lots": 2,
        "minimum_listing_calendar_months": 12,
    }
    value.update(overrides)
    return value


def _declare_exchange_identity(configuration):
    """Relabel one derived profile as if its days came from the exchange.

    Only the identity trio moves; the declared days themselves stay untouched so
    the profile is otherwise exactly what the caller declared.
    """
    configuration["calendar_id"] = OWNER_CALENDAR_ID
    configuration["schedule"]["calendar_id"] = OWNER_CALENDAR_ID
    configuration["calendar_digest"] = calendar_binding_digest(
        OWNER_CALENDAR_ID, tuple(configuration["schedule"]["trading_days"]),
    )
    return configuration


@contextmanager
def _derived_profile(tmp_path, *, minimal=None):
    """Derive a CONFIG/7 request from caller-declared days; nothing opens here."""
    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        workbench.execute(
            "initialize_account",
            {"command_key": "declared-init", "initial_cash": "100000.00"},
        )
        _save_model(profile, lease)
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        receipt = workbench.execute(
            "derive_daily_account_configuration",
            {"minimal": minimal if minimal is not None else _minimal()},
        )
        yield application, workbench, profile, lease, receipt
    finally:
        try:
            if application is not None:
                application.close()
        finally:
            lease.close()


def _configure_and_assemble(workbench, application, configuration, *, key):
    # configure_account accepts only a configuration this bootstrap issued.
    # Re-issuing the exact derived body is idempotent, and it is what lets the
    # exchange-labelled variant below reach the same save path.
    application.issue_derived_configuration(configuration)
    workbench.execute(
        "configure_account",
        {"command_key": f"{key}-configure", "configuration": configuration},
    )
    assembly = workbench.execute("assemble_account", {"command_key": f"{key}-assemble"})
    assert assembly["status"] == "ASSEMBLED"
    state = application.account_configuration()
    assert state["status"] == "CONFIGURED"
    return state["configuration"]


def _forbid_external_calls(monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    def forbidden(*_args, **_kwargs):
        raise AssertionError("a static declared-calendar open cannot call a provider")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_a, **_k: ())
    monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
    monkeypatch.setattr(resources_module.ObservedPaperMarketData, "probe", forbidden)


def test_declared_calendar_profile_opens_against_the_source_verified_owner(
    tmp_path, monkeypatch,
):
    with _derived_profile(tmp_path) as (application, workbench, profile, lease, receipt):
        assert receipt["status"] == "DERIVED"
        assert receipt["calendar_provenance"] == {"trading_days": "USER_DECLARED"}
        derived = receipt["configuration"]
        assert derived["calendar_id"] == _DERIVED_CALENDAR_ID
        assert derived["schedule"]["calendar_id"] == _DERIVED_CALENDAR_ID
        configuration = _configure_and_assemble(
            workbench, application, derived, key="declared",
        )
        assert configuration["calendar_id"] == _DERIVED_CALENDAR_ID
        assert configuration["schedule"]["calendar_id"] == _DERIVED_CALENDAR_ID
        assert configuration["schedule"]["trading_days"] == list(DECLARED_DAYS)

        _forbid_external_calls(monkeypatch)
        status = application.open_paper_application(command_key="declared-open")
        opened = application.paper_application
        assert status["host_origin"] == "OPENED_NOW"
        assert status["status"] == "NOT_READY"
        # The spec kept the caller's projection; the retained owner kept its own
        # source-verified exchange identity.  Both are true at once.
        assert opened.spec.calendar_id == _DERIVED_CALENDAR_ID
        assert tuple(opened.spec.calendar_days) == DECLARED_DAYS
        owner = application._config6_calendar_producer
        assert type(owner) is TradingCalendarProducer
        assert owner.calendar_id == OWNER_CALENDAR_ID
        assert owner.source == SOURCE_AKSHARE_SINA
        assert opened._calendar_source_owner is owner
        assert owner._profile_lease is lease
        assert lease.assert_store_path(owner.cache_path) == lease.assert_store_path(
            profile / "trading-calendar.json"
        )


def test_exchange_labelled_configuration_still_opens(tmp_path, monkeypatch):
    with _derived_profile(tmp_path) as (application, workbench, _profile, _lease, receipt):
        configuration = dict(receipt["configuration"])
        configuration["schedule"] = dict(receipt["configuration"]["schedule"])
        _declare_exchange_identity(configuration)
        saved = _configure_and_assemble(workbench, application, configuration, key="exchange")
        assert saved["calendar_id"] == OWNER_CALENDAR_ID
        assert saved["schedule"]["calendar_id"] == OWNER_CALENDAR_ID

        _forbid_external_calls(monkeypatch)
        status = application.open_paper_application(command_key="exchange-open")
        opened = application.paper_application
        assert status["host_origin"] == "OPENED_NOW"
        assert opened.spec.calendar_id == OWNER_CALENDAR_ID
        assert opened._calendar_source_owner is application._config6_calendar_producer


def test_declared_calendar_profile_reports_no_natural_observation_snapshot(
    tmp_path, monkeypatch,
):
    with _derived_profile(tmp_path) as (application, workbench, _profile, _lease, receipt):
        _configure_and_assemble(
            workbench, application, receipt["configuration"], key="declared-shadow",
        )
        _forbid_external_calls(monkeypatch)
        application.open_paper_application(command_key="declared-shadow-open")
        opened = application.paper_application
        assert opened.spec.calendar_id == _DERIVED_CALENDAR_ID
        assert opened._calendar_source_owner.calendar_id == OWNER_CALENDAR_ID
        # A declared projection is never graded as a verified calendar, so the
        # shadow snapshot path keeps returning nothing for this profile.
        assert opened._natural_observation_calendar_snapshot({
            "calendar_digest": opened.spec.account_configuration_digest,
        }) is None


def _unit_profile(tmp_path, lease_root):
    profile = tmp_path / lease_root
    profile.mkdir(parents=True, exist_ok=True)
    return profile


def test_validator_still_rejects_a_mismatched_exchange_calendar_id(tmp_path):
    profile = _unit_profile(tmp_path, "unit-profile")
    lease = ProfileLease.acquire(profile)
    try:
        owner = TradingCalendarProducer(profile, profile_lease=lease)
        assert owner.calendar_id == OWNER_CALENDAR_ID
        spec = SimpleNamespace(calendar_id="CN-EXCHANGE-SZSE")
        with pytest.raises(PaperApplicationError) as failure:
            _validate_calendar_source_owner(
                owner, profile=profile, profile_lease=lease, spec=spec,
            )
        assert failure.value.code == "PAPER_CALENDAR_SOURCE_OWNER_INVALID"
    finally:
        lease.close()


def test_validator_still_rejects_a_non_source_verified_owner(tmp_path):
    profile = _unit_profile(tmp_path, "unit-source-profile")
    lease = ProfileLease.acquire(profile)
    try:
        owner = TradingCalendarProducer(
            profile, profile_lease=lease, source="an-unverified-source",
        )
        for calendar_id in (OWNER_CALENDAR_ID, _DERIVED_CALENDAR_ID):
            with pytest.raises(PaperApplicationError) as failure:
                _validate_calendar_source_owner(
                    owner, profile=profile, profile_lease=lease,
                    spec=SimpleNamespace(calendar_id=calendar_id),
                )
            assert failure.value.code == "PAPER_CALENDAR_SOURCE_OWNER_INVALID"
    finally:
        lease.close()


def test_validator_still_rejects_a_cache_outside_the_profile(tmp_path):
    profile = _unit_profile(tmp_path, "unit-cache-profile")
    lease = ProfileLease.acquire(profile)
    try:
        # The producer constructor pins its cache target to the leased profile
        # root, so an owner holds a cache outside the profile only if that
        # target was rebound after construction.
        outside = tmp_path / "outside-the-profile.json"
        owner = TradingCalendarProducer(profile, profile_lease=lease)
        owner._profile_store_target = outside
        assert owner.cache_path == outside
        for calendar_id in (OWNER_CALENDAR_ID, _DERIVED_CALENDAR_ID):
            with pytest.raises(PaperApplicationError) as failure:
                _validate_calendar_source_owner(
                    owner, profile=profile, profile_lease=lease,
                    spec=SimpleNamespace(calendar_id=calendar_id),
                )
            assert failure.value.code == "PAPER_CALENDAR_SOURCE_OWNER_INVALID"
    finally:
        lease.close()


def test_validator_returns_none_without_an_owner(tmp_path):
    profile = _unit_profile(tmp_path, "unit-none-profile")
    lease = ProfileLease.acquire(profile)
    try:
        spec = SimpleNamespace(calendar_id=_DERIVED_CALENDAR_ID)
        assert _validate_calendar_source_owner(
            None, profile=profile, profile_lease=lease, spec=spec,
        ) is None
    finally:
        lease.close()
