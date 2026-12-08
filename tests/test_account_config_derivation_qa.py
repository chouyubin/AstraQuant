"""Independent QA probes for the derived account-configuration entry point.

This file is written by the QA reviewer, not the implementer.  It deliberately
re-derives every claim from first principles instead of re-running the
implementer's own assertions, and it tries to *break* the entry point with
adversarial input.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_account_config import (
    PaperAccountConfigError,
    _normalize_request,
    _derive_schedule_manifest,
    derive_account_request,
    expected_binding_digests,
    inspect_account_configuration,
)
from aq_next.paper_application import (
    open_assembled_paper_application,
    spec_from_account_configuration,
)
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_profile import (
    _canonical as profile_canonical,
    calendar_binding_digest,
    policy_binding_digest,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


TRADING_DAYS = ["2026-09-15", "2026-09-16"]
SYMBOLS = ["600000.SH", "000001.SZ"]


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
        _minimal(**overrides), account_id="acct-qa", initial_cash="125000.00"
    )


def _spec_inputs(derived):
    configuration = dict(derived)
    configuration["account_id"] = "acct-qa"
    configuration["initial_cash"] = "125000.00"
    return configuration


def _spec_from(derived):
    configuration = _spec_inputs(derived)
    return spec_from_account_configuration(
        configuration,
        model_grant_id=configuration["model_grant_id"],
        model_grant_version=configuration["model_grant_version"],
        model_account_id=configuration["model_account_id"],
        model_name=configuration["model_name"],
        model_provider_id=configuration["model_provider_id"],
    )


def test_D_stage1_interval_compiles_exchange_sessions_without_legacy_change():
    base = {
        "trading_days": list(TRADING_DAYS),
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
    }
    fifteen = _derive_schedule_manifest({
        **base,
        "research_interval_minutes": 15,
        "market_observation_interval_seconds": 60,
    })
    assert len(fifteen.run_times) == 16
    assert "11:15:00" in fifteen.run_times and "13:00:00" in fifteen.run_times
    assert "11:30:00" not in fifteen.run_times and "12:00:00" not in fifteen.run_times
    assert all("09:30:00" <= item < "11:30:00" or "13:00:00" <= item < "15:00:00"
               for item in fifteen.run_times)
    five = _derive_schedule_manifest({**base, "research_interval_minutes": 5})
    assert len(five.run_times) == 48
    legacy = _derive_schedule_manifest({"trading_days": list(TRADING_DAYS)})
    assert legacy.run_times == ("10:00:00", "14:00:00")
    with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_CADENCE_CONFLICT"):
        _derive_schedule_manifest({
            **base,
            "research_interval_minutes": 15,
            "schedule": {"run_times": ("10:00:00",)},
        })


# ---------------------------------------------------------------------------
# A. Core claim: derived digests describe the object that actually gets bound
# ---------------------------------------------------------------------------


def test_A1_derived_digests_equal_spec_digests_byte_for_byte():
    derived = _derive()
    spec = _spec_from(derived)
    assert derived["policy_digest"] == policy_binding_digest(spec.policy.manifest())
    assert derived["calendar_digest"] == calendar_binding_digest(
        spec.calendar_id, spec.calendar_days
    )
    # The policy identity and instrument set must also line up, otherwise a
    # matching digest would be a coincidence.
    assert derived["policy_id"] == spec.policy.policy_id
    assert tuple(derived["symbols"]) == spec.symbols
    assert derived["calendar_id"] == spec.calendar_id
    assert tuple(derived["schedule"]["trading_days"]) == spec.calendar_days


def test_A1b_derived_digests_equal_spec_digests_with_schedule_override():
    derived = _derive(
        schedule={
            "schedule_id": "custom-open",
            "version": 7,
            "calendar_id": "PAPER-CUSTOM",
            "run_times": ["09:45:00"],
            "freeze_time": "14:30:00",
            "max_lateness_seconds": 30,
        }
    )
    spec = _spec_from(derived)
    assert derived["policy_digest"] == policy_binding_digest(spec.policy.manifest())
    assert derived["calendar_digest"] == calendar_binding_digest(
        spec.calendar_id, spec.calendar_days
    )
    assert spec.calendar_id == "PAPER-CUSTOM"
    assert spec.schedule.schedule_id == "custom-open"
    assert spec.schedule.version == 7


def test_A2_changing_first_trading_day_changes_both_digests():
    first = _derive(trading_days=["2026-09-15", "2026-09-16"])
    second = _derive(trading_days=["2026-09-16", "2026-09-17"])
    # The policy's known_at is trading_days[0]; a different first day is a
    # different knowledge cutoff and must move the digest.
    assert first["policy_digest"] != second["policy_digest"]
    assert first["calendar_digest"] != second["calendar_digest"]
    # And each still equals what the bind path would compute.
    for derived in (first, second):
        spec = _spec_from(derived)
        assert derived["policy_digest"] == policy_binding_digest(spec.policy.manifest())


def test_A2b_policy_digest_is_really_bound_to_the_knowledge_cutoff():
    """Prove the digest is not merely shape-valid but cutoff-sensitive."""
    derived = _derive(trading_days=["2026-09-15", "2026-09-16"])
    wrong_cutoff = paper_default_policy_from_config(
        policy_id=derived["policy_id"],
        known_at="2026-09-16T00:00:00+08:00",  # second day, not first
        instruments=tuple(derived["symbols"]),
    )
    assert derived["policy_digest"] != policy_binding_digest(wrong_cutoff.manifest())


def test_A3_symbols_are_bound_into_the_policy_digest():
    one = _derive(symbols=["600000.SH"])
    two = _derive(symbols=["600000.SH", "000001.SZ"])
    assert one["policy_digest"] != two["policy_digest"]


# ---------------------------------------------------------------------------
# B. End-to-end usability
# ---------------------------------------------------------------------------


def _application(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    return application, lease, bootstrap_workbench_for(application)


class _Clock:
    value = "2026-09-15T18:01:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "QA_BOUNDED_CLOCK")


def test_B1_derived_configuration_saves_and_reads_back_configured(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-init", "initial_cash": "125000.00"}
        )
        receipt = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )
        assert receipt["status"] == "DERIVED"
        assert inspect_account_configuration(profile)["status"] == "UNCONFIGURED"

        saved = workbench.execute(
            "configure_account",
            {"command_key": "qa-cfg", "configuration": receipt["configuration"]},
        )
        assert saved["status"] == "CONFIGURED"

        readback = inspect_account_configuration(profile)
        assert readback["status"] == "CONFIGURED"
        body = readback["configuration"]
        assert body["policy_digest"] == receipt["configuration"]["policy_digest"]
        assert body["calendar_digest"] == receipt["configuration"]["calendar_digest"]
        # The saved configuration is self-consistent with the bind-time rebuild.
        spec = spec_from_account_configuration(
            body,
            model_grant_id=body["model_grant_id"],
            model_grant_version=body["model_grant_version"],
            model_account_id=body["model_account_id"],
            model_name=body["model_name"],
            model_provider_id=body["model_provider_id"],
        )
        assert body["policy_digest"] == policy_binding_digest(spec.policy.manifest())
        assert body["calendar_digest"] == calendar_binding_digest(
            spec.calendar_id, spec.calendar_days
        )
    finally:
        application.close()
        lease.close()


def _open_with_factory(profile, lease, configuration):
    """Open the assembled host with a controlled, offline resource factory."""

    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    try:
        budget.register_grant(
            BudgetGrant(
                str(configuration["model_grant_id"]),
                int(configuration["model_grant_version"]),
                str(configuration["model_account_id"]),
                BudgetKind.MODEL,
                "USD",
                Decimal("20"),
                Decimal("1"),
                20,
                128,
            )
        )
    except Exception:
        pass
    client = BudgetedModelClient(
        store=budget,
        grant_id=str(configuration["model_grant_id"]),
        provider_config=LLMProviderConfig(
            "openai-compatible", "http://127.0.0.1:1/v1",
            str(configuration["model_name"]), "qa-fixture-model", 30, 0,
        ),
        api_key=None,
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL,
            str(configuration["model_provider_id"]),
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
    )
    clock = _Clock()
    spec = spec_from_account_configuration(
        configuration,
        model_grant_id=str(configuration["model_grant_id"]),
        model_grant_version=int(configuration["model_grant_version"]),
        model_account_id=str(configuration["model_account_id"]),
        model_name=str(configuration["model_name"]),
        model_provider_id=str(configuration["model_provider_id"]),
    )
    return open_assembled_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _task: None,
    )


def test_B2_derived_configuration_assembles_opens_and_binds(tmp_path):
    """Full chain: derive -> configure -> assemble -> open -> bind."""
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-e2e-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        workbench.execute(
            "configure_account",
            {"command_key": "qa-e2e-cfg", "configuration": derived},
        )
        assembled = workbench.execute("assemble_account", {"command_key": "qa-e2e-asm"})
        assert assembled["status"] == "ASSEMBLED"
        configuration = workbench.status()["account_configuration"]["configuration"]
        account_id = workbench.status()["account_setup"]["account"]["account_id"]
        application.close()

        app = _open_with_factory(profile, lease, configuration)
        try:
            status = app.status()
            assert status["runtime"]["ledger"]["account_id"] == account_id
            assert status["runtime"]["ledger"]["cash"] == "125000.00"
            bind = app.bind_execution_policy(command_key="qa-e2e-bind")
            assert bind["status"] == "BOUND"
            ledger = app.status()["runtime"]["ledger"]
            bound_manifest = ledger["policy_bindings"][derived["policy_id"]]
            bound_days = ledger["calendar_bindings"][derived["calendar_id"]]
            # STRONGEST FORM OF THE CLAIM: the derived digest is literally the
            # sha256 of the manifest the ledger persisted at bind time.
            assert derived["policy_digest"] == hashlib.sha256(
                bound_manifest.encode("utf-8")
            ).hexdigest()
            assert derived["calendar_digest"] == calendar_binding_digest(
                derived["calendar_id"], tuple(bound_days)
            )
            assert bound_manifest == profile_canonical(
                paper_default_policy_from_config(
                    policy_id=derived["policy_id"],
                    known_at=f"{derived['schedule']['trading_days'][0]}T00:00:00+08:00",
                    instruments=tuple(derived["symbols"]),
                    minimum_listing_calendar_months=derived[
                        "minimum_listing_calendar_months"
                    ],
                ).manifest()
            ).decode("utf-8")
        finally:
            app.close()
    finally:
        try:
            application.close()
        except Exception:
            pass
        lease.close()


# ---------------------------------------------------------------------------
# C. Adversarial boundary probes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "symbols",
    [
        [],
        ["600000.SH", "600000.SH"],
        ["600000"],
        ["600000.XX"],
        ["600000.sh"],
        "600000.SH",
        [600000],
        [None],
        [""],
        ["CN.SH.600000"],
        ["600000.SH "],
    ],
)
def test_C1_invalid_symbols_rejected(symbols):
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(symbols=symbols)
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_C1b_symbols_over_128_rejected():
    symbols = [f"{index:06d}.SH" for index in range(129)]
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(symbols=symbols)
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_C1c_symbols_exactly_128_accepted():
    symbols = [f"{index:06d}.SH" for index in range(128)]
    derived = _derive(symbols=symbols)
    assert derived["symbols"] == symbols


@pytest.mark.parametrize(
    "field",
    ["symbols", "strategy_version", "model_name", "model_provider_id"],
)
def test_C2_missing_required_field_rejected(field):
    body = _minimal()
    body.pop(field)
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(body, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


def test_C2b_trading_days_is_optional_but_omitting_it_needs_a_calendar():
    """``trading_days`` moved from required to optional.

    The probe originally asserted it was required.  It is now the field the user
    is not supposed to have to supply, so the contract is: omitting it is fine
    when a verified calendar is provided, and a named error when neither the
    days nor a calendar is available -- never a silently invented week.
    """
    body = _minimal()
    body.pop("trading_days")

    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(body, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


@pytest.mark.parametrize(
    "extra",
    [
        {"policy_digest": "a" * 64},
        {"calendar_digest": "b" * 64},
        {"account_id": "x"},
        {"initial_cash": "1.00"},
        {"symbols_extra": []},
        {"schedule_id": "x"},
        {"trading_days_extra": []},
    ],
)
def test_C3_unknown_minimal_key_rejected(extra):
    body = _minimal()
    body.update(extra)
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(body, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


@pytest.mark.parametrize(
    "minimal",
    [
        None,
        ["600000.SH"],
        "minimal",
        42,
        (("symbols", ["600000.SH"]),),
    ],
)
def test_C4_non_dict_minimal_rejected(minimal):
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(minimal, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


@pytest.mark.parametrize(
    "trading_days",
    [
        [],
        "2026-09-15",
        ("2026-09-15",),
        ["2026-09-16", "2026-09-15"],  # unsorted
        ["2026-09-15", "2026-09-15"],  # duplicate
        ["2026-09-15", "2026-9-16"],   # not 10 chars
        ["20260915"],
        ["not-a-date"],
        [20260915],
        ["2026-09-15", None],
    ],
)
def test_C5_invalid_trading_days_rejected(trading_days):
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(trading_days=trading_days)
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


def test_C5b_trading_days_too_long_rejected():
    from datetime import date, timedelta

    start = date(2026, 1, 1)
    days = [(start + timedelta(days=index)).isoformat() for index in range(3661)]
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(trading_days=days)
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


@pytest.mark.parametrize(
    "schedule",
    [
        {"unknown_knob": 1},
        {"trading_days": ["2026-09-15"]},
        {"schema": "AQN-PAPER-SCHEDULE/1"},
        {"timezone": "UTC"},
        {"calendar_id": "X", "nested": {"a": 1}},
    ],
)
def test_C6_schedule_unknown_override_key_rejected(schedule):
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(schedule=schedule)
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


@pytest.mark.parametrize(
    "schedule",
    [
        {"run_times": ["16:00:00"]},          # outside window
        {"run_times": []},                    # empty
        {"run_times": "10:00:00"},            # not a list
        {"version": 0},                       # version < 1
        {"version": "1"},                     # not int
        {"schedule_id": ""},                  # empty identifier
        {"calendar_id": ""},                  # empty identifier
        {"schedule_id": "x" * 200},           # too long
        {"window_start": "16:00:00"},         # window inverted
        {"freeze_time": "09:00:00"},          # freeze before runs
        {"max_lateness_seconds": 99999},      # out of range
        {"max_clock_uncertainty_seconds": 999},
        {"run_times": ["10:00:00", "10:00:00"]},  # duplicate run times
    ],
)
def test_C7_schedule_illegal_override_value_rejected(schedule):
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(schedule=schedule)
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


def test_C8_derivation_is_deterministic():
    assert _derive() == _derive()
    assert _derive(schedule={"run_times": ["09:45:00"]}) == _derive(
        schedule={"run_times": ["09:45:00"]}
    )


def test_C9_derived_result_has_sixteen_identities_plus_listing_age_control():
    derived = _derive()
    assert len(derived) == 17
    assert set(derived) == {
        "strategy_version", "policy_id", "policy_digest", "calendar_id",
        "calendar_digest", "schedule_id", "schedule_version", "schedule",
        "symbols", "model_grant_id", "model_grant_version", "model_account_id",
        "model_name", "model_provider_id", "data_binding_id", "clock_binding_id",
        "minimum_listing_calendar_months",
    }
    assert derived["minimum_listing_calendar_months"] == 12
    # account_id / initial_cash must NOT leak into the request.
    assert "account_id" not in derived
    assert "initial_cash" not in derived
    assert "digest" not in derived


def test_C10_derived_model_grant_is_not_an_issued_grant(tmp_path):
    derived = _derive()
    grant_id = derived["model_grant_id"]
    # The id is a *derived* identity, not a lookup into any budget store.
    assert grant_id.startswith("paper-model-grant-")
    # Derivation writes nothing: no budget store, no grant file anywhere.
    assert not list(tmp_path.rglob("*"))
    # The id is bound to the model selection, not to a fixed constant.
    other = _derive(model_name="some-other-model")
    assert other["model_grant_id"] != grant_id
    assert other["model_account_id"] != derived["model_account_id"]
    # Deterministic for the same selection.
    assert _derive()["model_grant_id"] == grant_id
    # The digest it is built from is a plain sha256 of provider+name.
    expected = hashlib.sha256(
        f"{derived['model_provider_id']}\x00{derived['model_name']}".encode("utf-8")
    ).hexdigest()[:24]
    assert grant_id == f"paper-model-grant-{expected}"


def test_C11_legacy_sixteen_field_path_is_not_weakened():
    valid = {
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "a" * 64,
        "calendar_id": "SSE-2026",
        "calendar_digest": "b" * 64,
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
    # The structural strictness this probe guards is unchanged, but the baseline
    # body must now carry digests that describe the policy and calendar it
    # names: a placeholder is refused by the digest rule before any structural
    # check runs, which would mask what this test is actually about.
    valid["policy_digest"], valid["calendar_digest"] = expected_binding_digests(
        policy_id=valid["policy_id"],
        symbols=valid["symbols"],
        calendar_id=valid["calendar_id"],
        trading_days=valid["schedule"]["trading_days"],
    )
    _normalize_request(valid, account_id="a", initial_cash="125000.00")
    for missing in ("clock_binding_id", "policy_digest", "schedule", "symbols"):
        incomplete = {key: value for key, value in valid.items() if key != missing}
        with pytest.raises(PaperAccountConfigError) as failure:
            _normalize_request(incomplete, account_id="a", initial_cash="125000.00")
        assert failure.value.code == "ACCOUNT_CONFIG_REQUEST_INVALID"
    extra = dict(valid)
    extra["policy_manifest"] = {}
    with pytest.raises(PaperAccountConfigError) as failure:
        _normalize_request(extra, account_id="a", initial_cash="125000.00")
    assert failure.value.code == "ACCOUNT_CONFIG_REQUEST_INVALID"


def test_C12_placeholder_digests_are_rejected_by_the_save_path(tmp_path):
    """Regression guard for the fix to the gap this probe originally found.

    When the derivation entry point was added, the save path still checked only
    the 64-hex shape, so a hand-written placeholder was stored as CONFIGURED and
    the binding path never noticed.  The write path now rebuilds the policy and
    calendar the configuration names and refuses a mismatch, so the placeholder
    can no longer reach disk.  This probe is kept -- inverted -- as the guard
    that the fix stays in place.
    """
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-ph-init", "initial_cash": "125000.00"}
        )
        payload = {
            "strategy_version": "paper-default@1",
            "policy_id": "PAPER_DEFAULT_POLICY",
            "policy_digest": "a" * 64,
            "calendar_id": "SSE-2026",
            "calendar_digest": "b" * 64,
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
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account", {"command_key": "qa-ph-cfg", "configuration": payload}
            )
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
    finally:
        application.close()
        lease.close()


def test_C13_derive_action_rejects_unknown_envelope(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-env-init", "initial_cash": "125000.00"}
        )
        for payload in (
            {"minimal": _minimal(), "extra": 1},
            {"payload": _minimal()},
            {"minimal": _minimal(), "account_id": "spoofed"},
        ):
            with pytest.raises(BootstrapApplicationError) as failure:
                workbench.execute("derive_account_configuration", payload)
            assert failure.value.code == "ACCOUNT_CONFIGURATION_REQUEST_INVALID"
    finally:
        application.close()
        lease.close()


def test_C14_derive_action_uses_the_real_account_identity(tmp_path):
    """A spoofed account_id in ``minimal`` cannot survive into the request."""
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-id-init", "initial_cash": "77777.00"}
        )
        # account_id is not an accepted minimal key, so it must be refused.
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_account_configuration",
                {"minimal": _minimal(account_id="attacker")},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"
    finally:
        application.close()
        lease.close()


def test_C16_derived_request_survives_a_json_round_trip():
    derived = _derive()
    wire = json.loads(json.dumps(derived))
    assert wire == derived
    # The value that crosses the wire must still pass the save-path validator.
    normalized = _normalize_request(wire, account_id="acct-qa", initial_cash="125000.00")
    assert normalized["policy_digest"] == derived["policy_digest"]
    assert normalized["calendar_digest"] == derived["calendar_digest"]
    assert normalized["schedule"]["trading_days"] == derived["schedule"]["trading_days"]


def test_C17_schedule_version_above_legacy_bound_fails_closed():
    # ScheduleManifest has no upper bound; the legacy validator does.  The
    # derivation must not let the larger value reach the save path unchecked.
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(schedule={"version": 2_147_483_648})
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_C18_explicit_none_schedule_behaves_like_absent():
    # Documented behaviour: ``schedule`` is optional, and None is treated as
    # "use defaults" rather than as an invalid override.
    assert _derive(schedule=None) == _derive()


def test_C19_saving_the_same_derived_configuration_is_idempotent(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-idem-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        first = workbench.execute(
            "configure_account", {"command_key": "qa-idem-cfg", "configuration": derived}
        )
        second = workbench.execute(
            "configure_account", {"command_key": "qa-idem-cfg", "configuration": derived}
        )
        assert first == second
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account", {"command_key": "qa-idem-cfg-2", "configuration": derived}
            )
        assert failure.value.code == "ACCOUNT_ALREADY_CONFIGURED"
    finally:
        application.close()
        lease.close()


def test_C20_derived_configuration_cannot_be_mutated_after_derivation(tmp_path):
    """A tampered derived request must fail at save, not silently bind."""
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "qa-tamper-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        tampered = dict(derived)
        tampered["policy_digest"] = "a" * 64
        # The shape check alone would have let this through.  The write path now
        # rebuilds the policy the configuration names and refuses a digest that
        # does not describe it, so the tamper never reaches disk.
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account", {"command_key": "qa-tamper-cfg", "configuration": tampered}
            )
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
    finally:
        application.close()
        lease.close()


def test_C21_derived_grant_id_is_not_a_registered_grant(tmp_path, isolated_profile_lease_factory):
    """The derived id cannot pass as an issued grant by itself."""
    from aq_next.providers.budgeted import BudgetedProviderError

    derived = _derive()
    store = BudgetStore(
        tmp_path / "model-budget.sqlite3",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    store.register_grant(
        BudgetGrant(
            "some-other-grant", 1, "other-account", BudgetKind.MODEL,
            "USD", Decimal("20"), Decimal("1"), 20, 128,
        )
    )
    # No store entry exists for the derived id, so a client bound to it is
    # refused: the id is an identity, not a verified issued grant.
    with pytest.raises(BudgetedProviderError) as failure:
        BudgetedModelClient(
            store=store,
            grant_id=derived["model_grant_id"],
            provider_config=LLMProviderConfig(
                "openai-compatible", "http://127.0.0.1:1/v1", "qwen3-4b", "m", 30, 0
            ),
            api_key=None,
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "llama-cpp"
            ),
            request_worst_cost="1",
            max_output_tokens=128,
            timeout_seconds=2,
        )
    assert failure.value.code == "GRANT_NOT_FOUND"


def test_C15_derived_request_rejects_non_json_scalars():
    """Derived request must stay JSON-serialisable for the save path."""
    derived = _derive()
    json.dumps(derived)  # must not raise
    # A float / bool masquerading as an identifier is refused.
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(strategy_version=1)
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(model_name=True)
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
    with pytest.raises(PaperAccountConfigError) as failure:
        _derive(model_provider_id=None)
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
