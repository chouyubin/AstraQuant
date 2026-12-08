"""Derived account configuration: real digests from a small human selection.

The legacy 16 identity fields stay exact and unchanged. These tests cover the
additive entry point that fills them from real policy/calendar objects and
returns effective account controls, so the browser never invents a digest.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_account_config import (
    FILE_NAME,
    PaperAccountConfigError,
    _normalize_request,
    derive_account_request,
    inspect_account_configuration,
)
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.persistence.profile_lease import ProfileLease


TRADING_DAYS = ["2026-09-15", "2026-09-16"]
SYMBOLS = ["600000.SH", "000001.SZ"]
PLACEHOLDER_POLICY = "a" * 64
PLACEHOLDER_CALENDAR = "b" * 64


def _minimal(**overrides):
    body = {
        "symbols": list(SYMBOLS),
        "strategy_version": "paper-default@1",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "trading_days": list(TRADING_DAYS),
    }
    body.update(overrides)
    return body


def _derive(**overrides):
    return derive_account_request(
        _minimal(**overrides), account_id="acct-derived", initial_cash="125000.00"
    )


def _legacy_payload(**overrides):
    body = {
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": PLACEHOLDER_POLICY,
        "calendar_id": "SSE-2026",
        "calendar_digest": PLACEHOLDER_CALENDAR,
        "schedule_id": "intraday-open",
        "schedule_version": 1,
        "schedule": {
            "schedule_id": "intraday-open",
            "version": 1,
            "calendar_id": "SSE-2026",
            "trading_days": list(TRADING_DAYS),
            "run_times": ["10:00:00"],
            "window_start": "09:30:00",
            "window_end": "15:00:00",
            "freeze_time": "15:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
            "schema": "AQN-PAPER-SCHEDULE/1",
        },
        "symbols": list(SYMBOLS),
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    body.update(overrides)
    return body


def _application(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    return application, lease, bootstrap_workbench_for(application)


def test_derived_request_passes_the_legacy_validator():
    derived = _derive()
    # The legacy identities plus the derived default listing-age control.
    assert len(derived) == 17
    assert derived["minimum_listing_calendar_months"] == 12
    normalized = _normalize_request(
        derived, account_id="acct-derived", initial_cash="125000.00"
    )
    assert normalized["symbols"] == SYMBOLS
    assert normalized["schedule"]["trading_days"] == TRADING_DAYS
    assert normalized["calendar_id"] == derived["calendar_id"]


def test_derived_digests_match_the_real_binding_computation():
    derived = _derive()
    policy = paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at=f"{TRADING_DAYS[0]}T00:00:00+08:00",
        instruments=tuple(SYMBOLS),
        minimum_listing_calendar_months=derived["minimum_listing_calendar_months"],
    )
    assert derived["policy_id"] == policy.policy_id
    assert derived["policy_digest"] == policy_binding_digest(policy.manifest())
    assert derived["calendar_digest"] == calendar_binding_digest(
        derived["calendar_id"], tuple(TRADING_DAYS)
    )


def test_derived_digests_are_not_browser_placeholders():
    derived = _derive()
    # The shipped workbench form submits 64 "a"/64 "b" literal placeholders.
    # Derivation must never reproduce them.
    assert derived["policy_digest"] != PLACEHOLDER_POLICY
    assert derived["calendar_digest"] != PLACEHOLDER_CALENDAR
    assert set(derived["policy_digest"]) != {"a"}
    assert set(derived["calendar_digest"]) != {"b"}


def test_schedule_override_is_honoured_and_still_valid():
    derived = _derive(
        schedule={
            "schedule_id": "custom-open",
            "version": 3,
            "calendar_id": "PAPER-CUSTOM",
            "run_times": ["09:45:00"],
            "freeze_time": "14:30:00",
        }
    )
    assert derived["schedule_id"] == "custom-open"
    assert derived["schedule_version"] == 3
    assert derived["calendar_id"] == "PAPER-CUSTOM"
    assert derived["schedule"]["run_times"] == ["09:45:00"]
    assert derived["schedule"]["freeze_time"] == "14:30:00"
    # The calendar digest must follow the overridden calendar, not the default.
    assert derived["calendar_digest"] == calendar_binding_digest(
        "PAPER-CUSTOM", tuple(TRADING_DAYS)
    )
    _normalize_request(derived, account_id="a", initial_cash="125000.00")


def test_missing_required_minimal_field_is_rejected():
    for field in (
        "symbols",
        "strategy_version",
        "model_name",
        "model_provider_id",
    ):
        body = _minimal()
        body.pop(field)
        with pytest.raises(PaperAccountConfigError) as failure:
            derive_account_request(body, account_id="a", initial_cash="125000.00")
        assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


def test_omitting_trading_days_without_a_calendar_is_an_explicit_error():
    """``trading_days`` is optional, but omitting it needs a verified calendar.

    It used to be required.  It is now the field the user should not have to
    supply, so the failure mode when neither the days nor a calendar is given
    must name the missing input rather than silently inventing a week.
    """
    body = _minimal()
    body.pop("trading_days")

    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(body, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


def test_unknown_minimal_field_is_rejected():
    body = _minimal()
    body["policy_digest"] = PLACEHOLDER_POLICY
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(body, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


def test_non_mapping_minimal_is_rejected():
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(["600000.SH"], account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


@pytest.mark.parametrize(
    "symbols",
    [
        ["600000"],  # missing exchange suffix
        ["600000.XX"],  # unsupported exchange
        ["600000.SH", "600000.SH"],  # duplicate
        [],  # empty
        "600000.SH",  # not a list
        [600000],  # not a string
    ],
)
def test_invalid_symbols_are_rejected(symbols):
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(symbols=symbols)
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_invalid_schedule_override_is_rejected():
    # A run time outside the frozen window cannot form a real schedule.
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(schedule={"run_times": ["16:00:00"]})
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"
    # An unknown override key is a request-shape error, not a silent ignore.
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(schedule={"trading_days": list(TRADING_DAYS)})
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


def test_invalid_trading_days_are_rejected():
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(trading_days=["2026-09-16", "2026-09-15"])  # unsorted
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(trading_days="2026-09-15")  # not a list
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


def test_derivation_is_deterministic():
    first = _derive()
    second = _derive()
    assert first == second
    # Overrides must be equally stable.
    assert _derive(schedule={"run_times": ["09:45:00"]}) == _derive(
        schedule={"run_times": ["09:45:00"]}
    )


def test_legacy_path_is_not_weakened():
    # A payload whose field set does not match is still refused verbatim.
    incomplete = _legacy_payload()
    incomplete.pop("clock_binding_id")
    with pytest.raises(PaperAccountConfigError) as failure:
        _normalize_request(
            incomplete, account_id="a", initial_cash="125000.00"
        )
    assert failure.value.code == "ACCOUNT_CONFIG_REQUEST_INVALID"


def test_derived_configuration_saves_and_matches_bound_policy(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        initialized = workbench.execute(
            "initialize_account", {"command_key": "init-d", "initial_cash": "125000.00"}
        )
        receipt = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )
        assert receipt["status"] == "DERIVED"
        derived = receipt["configuration"]
        # Derivation must not save anything on its own.
        assert inspect_account_configuration(profile)["status"] == "UNCONFIGURED"

        saved = workbench.execute(
            "configure_account",
            {"command_key": "cfg-d", "configuration": derived},
        )
        assert saved["status"] == "CONFIGURED"
        assert saved["account_id"] == initialized["account_id"]
        assert saved["initial_cash"] == "125000.00"
        assert saved["policy_digest"] == derived["policy_digest"]
        assert saved["calendar_digest"] == derived["calendar_digest"]
        # The saved digests describe the very policy the open path will bind.
        policy = paper_default_policy_from_config(
            policy_id=saved["policy_id"],
            known_at=f"{saved['schedule']['trading_days'][0]}T00:00:00+08:00",
            instruments=tuple(saved["symbols"]),
            minimum_listing_calendar_months=saved["minimum_listing_calendar_months"],
        )
        assert saved["policy_digest"] == policy_binding_digest(policy.manifest())
        assert saved["calendar_digest"] == calendar_binding_digest(
            saved["calendar_id"], tuple(saved["schedule"]["trading_days"])
        )
    finally:
        application.close()
        lease.close()


def test_derive_action_requires_initialized_account(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_account_configuration", {"minimal": _minimal()}
            )
        assert failure.value.code == "ACCOUNT_NOT_INITIALIZED"
        assert not (profile / FILE_NAME).exists()
    finally:
        application.close()
        lease.close()


def test_derive_action_rejects_bad_envelope(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "init-e", "initial_cash": "125000.00"}
        )
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("derive_account_configuration", {"minimal": _minimal(), "extra": 1})
        assert failure.value.code == "ACCOUNT_CONFIGURATION_REQUEST_INVALID"
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("derive_account_configuration", {"payload": _minimal()})
        assert failure.value.code == "ACCOUNT_CONFIGURATION_REQUEST_INVALID"
    finally:
        application.close()
        lease.close()


def test_derive_action_reports_stable_derivation_error(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "init-f", "initial_cash": "125000.00"}
        )
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_account_configuration",
                {"minimal": _minimal(symbols=["600000"])},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
    finally:
        application.close()
        lease.close()


# --- the calendar-sourced path ----------------------------------------------
#
# ``trading_days`` used to be a required field, which made the user responsible
# for the exchange schedule.  It is now optional: supplying a verified calendar
# lets the days come from the source.  Supplying them is still allowed and is
# reported as declared, so the two are never confused.


def _fixture_calendar(days):
    from aq_next.data.trading_calendar import GRADE_SOURCE_VERIFIED, build_calendar

    return build_calendar(
        days=days,
        market="CN",
        calendar_id="CN-EXCHANGE-SSE",
        source="fixture-sina",
        source_grade=GRADE_SOURCE_VERIFIED,
        acquired_at="2026-09-19T14:00:00+08:00",
    )


UPCOMING_DAYS = tuple(
    f"2026-09-{day:02d}" for day in (21, 22, 23, 24, 28, 29, 30)
) + tuple(f"2026-10-{day:02d}" for day in (8, 9, 12, 13, 14, 15, 16, 19, 20, 21, 22, 23, 26, 27, 28))


def test_deriving_without_trading_days_reads_them_from_a_verified_calendar():
    body = _minimal()
    body.pop("trading_days")
    calendar = _fixture_calendar(UPCOMING_DAYS)

    derived = derive_account_request(
        body, account_id="a", initial_cash="125000.00",
        calendar=calendar, as_of="2026-09-19",
    )

    assert derived["schedule"]["trading_days"] == list(UPCOMING_DAYS[:20])
    assert set(derived) == {
        "strategy_version", "policy_id", "policy_digest", "calendar_id", "calendar_digest",
        "schedule_id", "schedule_version", "schedule", "symbols", "model_grant_id",
        "model_grant_version", "model_account_id", "model_name", "model_provider_id",
        "data_binding_id", "clock_binding_id", "minimum_listing_calendar_months",
    }
    assert derived["minimum_listing_calendar_months"] == 12


def test_the_calendar_sourced_days_are_what_the_digest_binds():
    """The digest must describe the days actually taken from the calendar."""
    body = _minimal()
    body.pop("trading_days")
    calendar = _fixture_calendar(UPCOMING_DAYS)

    derived = derive_account_request(
        body, account_id="a", initial_cash="125000.00",
        calendar=calendar, as_of="2026-09-19",
    )

    assert derived["calendar_digest"] == calendar_binding_digest(
        derived["calendar_id"], tuple(derived["schedule"]["trading_days"])
    )


@pytest.mark.parametrize("binding", ["PAPER-DEFAULT-DATA", "EFINANCE", "AKSHARE", "LOCAL_REPLAY"])
def test_derivation_preserves_an_explicit_data_binding(binding):
    assert _derive(data_binding_id=binding)["data_binding_id"] == binding


def test_clock_binding_defaults_to_microsoft_and_accepts_only_registered_choices():
    assert _derive()["clock_binding_id"] == "PAPER-DEFAULT-CLOCK"
    assert _derive(clock_binding_id="system-clock")["clock_binding_id"] == "system-clock"
    cloudflare = _derive(clock_binding_id="PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1")
    assert cloudflare["clock_binding_id"] == "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"

    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(clock_binding_id="time.cloudflare.com")
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
    assert str(failure.value).endswith("clock_binding_id")

    cloudflare["clock_binding_id"] = "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V2"
    with pytest.raises(PaperAccountConfigError) as failure:
        _normalize_request(cloudflare, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_derivation_rejects_invalid_explicit_data_binding():
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(data_binding_id="bad binding")
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
    assert str(failure.value).endswith("data_binding_id")


def test_a_declared_list_still_wins_over_the_calendar():
    """An operator may pin an exact window; that is declared, not verified."""
    body = _minimal(trading_days=["2026-09-21", "2026-09-22"])
    calendar = _fixture_calendar(UPCOMING_DAYS)

    derived = derive_account_request(
        body, account_id="a", initial_cash="125000.00",
        calendar=calendar, as_of="2026-09-19",
    )

    assert derived["schedule"]["trading_days"] == ["2026-09-21", "2026-09-22"]


def test_insufficient_calendar_coverage_is_refused_not_shortened():
    body = _minimal()
    body.pop("trading_days")
    calendar = _fixture_calendar(("2026-09-21", "2026-09-22"))

    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(
            body, account_id="a", initial_cash="125000.00",
            calendar=calendar, as_of="2026-09-19",
        )
    assert failure.value.code == "ACCOUNT_CONFIG_CALENDAR_COVERAGE_INSUFFICIENT"


def test_the_derive_action_reports_calendar_provenance(tmp_path):
    """The grade is reported separately from the digest, so it stays visible."""
    from datetime import datetime, timezone
    from unittest import mock

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "init-cal", "initial_cash": "125000.00"}
        )
        calendar = _fixture_calendar(UPCOMING_DAYS)
        body = _minimal()
        body.pop("trading_days")

        from aq_next.data import trading_calendar as calendar_module
        from aq_next import paper_bootstrap as bootstrap_module

        class FrozenDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                value = datetime(2026, 9, 19, 6, 0, tzinfo=timezone.utc)
                return value if tz is None else value.astimezone(tz)

        with mock.patch.object(
            calendar_module.TradingCalendarProducer, "upcoming",
            return_value=(calendar, UPCOMING_DAYS[:20]),
        ), mock.patch.object(bootstrap_module, "datetime", FrozenDateTime):
            receipt = workbench.execute(
                "derive_account_configuration", {"minimal": body}
            )

        provenance = receipt["calendar_provenance"]
        assert provenance["trading_days"] == "SOURCE_VERIFIED"
        assert provenance["source_grade"] == "SOURCE_VERIFIED"
        assert provenance["source"] == "fixture-sina"
        assert provenance["day_count"] == 20
        assert provenance["first_day"] == UPCOMING_DAYS[0]
    finally:
        application.close()
        lease.close()


def test_the_derive_action_reports_a_declared_list_as_declared(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "init-dec", "initial_cash": "125000.00"}
        )
        receipt = workbench.execute(
            "derive_account_configuration",
            {"minimal": _minimal(trading_days=["2026-09-21", "2026-09-22"])},
        )
        assert receipt["calendar_provenance"] == {"trading_days": "USER_DECLARED"}
    finally:
        application.close()
        lease.close()
