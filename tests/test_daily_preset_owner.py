"""CONTROLLED CONFIG/7 daily preset owner wiring; no network, pump or forged READY.

The host is the original account/config/assembly/bootstrap owner chain opened
through the original factory with ``auto_tick=False``: no background pump, no
forged counter, READY flag or published qualification.  Source, model and clock
prerequisites stay missing on purpose, so every report below shows the original
owner's real denials instead of a fabricated authorization.

These qualification fixtures rebuild records through the original typed codec
and derivation-context contract to isolate the owner's denials. Actual CONFIG/7
Service-to-Workspace persistence is covered separately in
``test_daily_preset_workspace.py``; these fixtures do not prove that chain.
"""
from __future__ import annotations

import copy
import hashlib
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

import aq_next.paper_account_config as account_config
import aq_next.paper_application as paper_application_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.paper_daily_market_data import (
    supported_daily_fact_provider_contract_ids,
)
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import (
    SCHEMA_V6,
    SCHEMA_V7,
    save_account_configuration,
)
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_presets import PaperPresetError, PaperPresetService
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from aq_next.research.team_binding import MODEL_ROLE_IDS
from aq_next.strategy_workspace import StrategyWorkspaceStore

from test_daily_account_config import request as daily_configuration
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


@pytest.fixture
def daily_preset_host(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)

    original_open = paper_application_module.open_assembled_paper_application

    def open_without_workers(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application",
        open_without_workers,
    )

    catalog = AccountCatalog(tmp_path / "daily-preset-catalog")
    created = catalog.create_account(
        name="CONTROLLED daily preset owner", initial_cash="100000.00",
        command_key="controlled-daily-preset-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        route, _config = _controlled_model_binding(profile, profile_lease=lease)
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        payload = daily_configuration(created["account_id"], routes=routes)
        payload["data_binding_id"] = "EFINANCE"
        save_account_configuration(
            profile, profile_lease=lease,
            command_key="controlled-daily-preset-save", configuration=payload,
        )
        assemble_account_siblings(
            profile, lease, command_key="controlled-daily-preset-assemble",
        )
        bootstrap = create_bootstrap_application(profile, lease)
        bootstrap.open_paper_application(command_key="controlled-daily-preset-open")
        bootstrap.bind_execution_policy(command_key="controlled-daily-preset-bind")
        application = bootstrap.paper_application
        assert application is not None
        assert application.spec.account_configuration_schema == SCHEMA_V7
        assert application._scheduler_thread is application._research_thread is None
        resources = bootstrap._paper_resources
        owner = resources._runtime_qualification_owner
        workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        state_before = (owner._published, owner._generation, owner._revoked)
        service = PaperPresetService(application=application, workspace=workspace)
        state_after = (owner._published, owner._generation, owner._revoked)
        application.bind_preset_service(service)
        yield SimpleNamespace(
            profile=profile, lease=lease, bootstrap=bootstrap,
            application=application, resources=resources, owner=owner,
            workspace=workspace, service=service,
            qualification_before=state_before, qualification_after=state_after,
        )
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


def _base_body(host) -> dict:
    binding = host.resources.runtime_qualification_binding()
    return json.loads(binding["configuration_canonical_json"])


def _preset_report(host, record):
    return host.owner.inspect_preset(
        resources=host.resources,
        application=host.application,
        profile_lease=host.lease,
        execution_policy=host.application._spec.policy,
        preset_record=record,
    )


def _rows(report) -> dict:
    return {row.key: row for row in report.dependencies}


def _assert_preset_rows_admitted(report) -> None:
    rows = _rows(report)
    assert rows["preset.derivation"].state == "VERIFIED"
    assert rows["preset.policy_binding"].state == "VERIFIED"
    assert rows["preset.binding"].state == "VERIFIED"
    assert not [
        code for code in report.reason_codes if code.startswith("PAPER_PRESET_")
    ]
    # Real source/model/clock prerequisites stay missing, so the owner never
    # upgrades a daily preset to ADMISSIBLE on this controlled host.
    assert report.state == "NOT_READY"
    assert report.reason_codes


def _derived_record(host, base, changes, *, command_key):
    """Assemble the exact record ``PaperPresetService.create`` would archive."""
    target = account_config.derive_executable_preset_configuration(
        base, changes, command_key=command_key,
    )
    preset_id = "PAPER-PRESET-" + hashlib.sha256(
        (base["account_id"] + "\x00" + command_key).encode("utf-8"),
    ).hexdigest()[:24]
    unsigned = {
        "schema": account_config.EXECUTABLE_PRESET_SCHEMA,
        "preset_id": preset_id,
        "preset_version": 1,
        "parent": None,
        "account_id": base["account_id"],
        "strategy_version": target["strategy_version"],
        "account_configuration": {
            "schema": target["schema"],
            "digest": target["digest"],
            "body": target,
        },
    }
    preset_digest = account_config.executable_preset_digest(unsigned)
    record = {**unsigned, "preset_digest": preset_digest}
    record["_preset_derivation_context"] = {
        "schema": "AQN-PAPER-PRESET-DERIVATION-CONTEXT/1",
        "base_configuration": dict(base),
        "lineage": [{
            "preset": {**unsigned, "preset_digest": preset_digest},
            "changes": dict(changes),
        }],
    }
    return record, target


def _reseal(record: dict) -> None:
    unsigned = {
        field: record[field] for field in account_config._EXECUTABLE_PRESET_DIGEST_FIELDS
    }
    record["preset_digest"] = account_config.executable_preset_digest(unsigned)


def test_config7_preset_service_binds_issued_owners_without_qualifying(
    daily_preset_host,
):
    host = daily_preset_host
    owner = host.owner

    assert host.service._application is host.application
    assert host.service._profile_lease is host.lease
    assert host.service._account_id == host.application.spec.account_id
    # Construction is a pure binding check: no probe, publication or issuance.
    assert host.qualification_before == host.qualification_after
    assert owner._published is None
    # The original factory ran without a background pump.
    assert host.application._scheduler_thread is host.application._research_thread is None
    assert host.application._scheduler_iteration_active == 0
    # Source/model prerequisites are still missing; nothing here upgrades them.
    assert host.application.status()["status"] != "READY"
    assert host.application.spec.model_ready is False
    assert host.application.spec.paper_fill_ready is False


def test_config7_daily_risk_preset_admits_derived_daily_bundle(daily_preset_host):
    host = daily_preset_host
    base = _base_body(host)

    record, target = _derived_record(
        host, base,
        {"risk_envelope": {"max_position_lots": 3, "max_cash_fraction": "0.25"}},
        command_key="daily-preset-risk-v1",
    )

    assert target["schema"] == SCHEMA_V7
    assert not {
        "minute_bar_source_provider_contract_ids", "execution_bundle",
        "phase_execution_binding",
    } & set(target)
    assert target["daily_bar_source_provider_contract_ids"] == (
        base["daily_bar_source_provider_contract_ids"]
    )
    assert target["schedule"] == base["schedule"]
    assert target["schedule_version"] == base["schedule_version"]
    assert target["calendar_id"] == base["calendar_id"]
    assert target["calendar_digest"] == base["calendar_digest"]
    assert target["policy_id"] != base["policy_id"]
    manifest = target["daily_execution_bundle"]["policy_manifest"]
    assert manifest["implementation"] == "paper-default-policy/10"
    assert account_config._preset_policy_risk_terms(manifest) == (3, "0.25", 12)
    assert account_config._preset_policy_nonrisk_projection(
        base["daily_execution_bundle"]["policy_manifest"],
    ) == account_config._preset_policy_nonrisk_projection(manifest)
    assert account_config.validate_executable_preset_policy_binding(
        base, target,
    )["risk_changed"] is True

    report = _preset_report(host, record)
    _assert_preset_rows_admitted(report)
    assert "preset.configuration" not in _rows(report)
    assert report.configuration_digest == target["digest"]
    assert report.policy_digest == target["policy_digest"]


def test_config7_scope_preset_keeps_schedule_source_and_identity(daily_preset_host):
    host = daily_preset_host
    base = _base_body(host)

    record, target = _derived_record(
        host, base,
        {"exclude_symbols": ["000001.SZ"], "research_universe_max": 8},
        command_key="daily-preset-scope-v1",
    )

    assert target["exclude_symbols"] == ["000001.SZ"]
    assert target["research_universe_max"] == 8
    assert target["daily_execution_bundle"] == base["daily_execution_bundle"]
    assert target["daily_bar_source_provider_contract_ids"] == (
        base["daily_bar_source_provider_contract_ids"]
    )
    assert target["policy_id"] == base["policy_id"]
    assert target["policy_digest"] == base["policy_digest"]
    assert target["schedule"] == base["schedule"]
    assert target["schedule_version"] == base["schedule_version"]

    report = _preset_report(host, record)
    _assert_preset_rows_admitted(report)


def test_config7_listing_months_edit_is_derived_and_admitted(daily_preset_host):
    host = daily_preset_host
    base = _base_body(host)

    record, target = _derived_record(
        host, base,
        {"risk_envelope": {"minimum_listing_calendar_months": 6}},
        command_key="daily-preset-listing-months-v1",
    )

    assert target["minimum_listing_calendar_months"] == 6
    manifest = target["daily_execution_bundle"]["policy_manifest"]
    assert manifest["listing_age_policy"]["minimum_months"] == 6
    assert target["policy_id"] != base["policy_id"]
    assert account_config._preset_policy_nonrisk_projection(
        base["daily_execution_bundle"]["policy_manifest"],
    ) == account_config._preset_policy_nonrisk_projection(manifest)
    assert target["schedule"] == base["schedule"]
    assert target["daily_bar_source_provider_contract_ids"] == (
        base["daily_bar_source_provider_contract_ids"]
    )
    assert account_config.validate_executable_preset_policy_binding(
        base, target,
    )["risk_changed"] is True

    report = _preset_report(host, record)
    _assert_preset_rows_admitted(report)
    assert "preset.configuration" not in _rows(report)


def test_config7_minute_cadence_edit_is_refused_before_any_record(
    daily_preset_host,
):
    host = daily_preset_host
    account_id = host.application.spec.account_id
    before = host.workspace.list_executable_presets(expected_account_id=account_id)
    base_digest = _base_body(host)["digest"]

    with pytest.raises(PaperPresetError) as excinfo:
        host.service.create({
            "command_key": "daily-preset-minute-cadence",
            "title": "Minute cadence edit",
            "changes": {"research_interval_minutes": 15},
        })

    assert excinfo.value.code == "PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED"
    after = host.workspace.list_executable_presets(expected_account_id=account_id)
    assert after == before
    assert _base_body(host)["digest"] == base_digest


def test_config7_preset_refuses_source_mutation_and_schema_downgrade(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    base = _base_body(host)
    record, _target = _derived_record(
        host, base, {"risk_envelope": {"max_position_lots": 3}},
        command_key="daily-preset-forged-denials",
    )

    # The untouched fixture must reach the original derivation row first;
    # this proves the negative case starts from a real verified lineage.
    baseline_report = _preset_report(host, record)
    _assert_preset_rows_admitted(baseline_report)

    source_forged = copy.deepcopy(record)
    # deepcopy preserves the outer/lineage account_configuration alias.  Keep
    # the lineage independently intact so the tampered outer body is compared
    # against the original derived record instead of invalidating its digest.
    lineage_preset = source_forged["_preset_derivation_context"]["lineage"][0][
        "preset"
    ]
    lineage_preset["account_configuration"] = copy.deepcopy(
        lineage_preset["account_configuration"],
    )
    body = source_forged["account_configuration"]["body"]
    alternate_source = next(
        contract_id
        for contract_id in supported_daily_fact_provider_contract_ids()
        if contract_id not in body["daily_bar_source_provider_contract_ids"]
    )
    body["daily_bar_source_provider_contract_ids"] = [alternate_source]
    manifest = body["daily_execution_bundle"]["policy_manifest"]
    manifest["daily_open_simulation"]["source_provider_contract_ids"] = [
        alternate_source,
    ]
    body["policy_digest"] = account_config.policy_binding_digest(manifest)
    body["digest"] = account_config._body_digest(body)
    source_forged["account_configuration"]["digest"] = body["digest"]
    _reseal(source_forged)
    forged_report = _preset_report(host, source_forged)
    forged_row = _rows(forged_report)["preset.derivation"]
    assert forged_report.state == "NOT_READY"
    assert forged_row.state == "INVALID"
    assert forged_row.reason_code == "PAPER_PRESET_CONFIGURATION_DERIVATION_MISMATCH"
    assert "PAPER_PRESET_CONFIGURATION_DERIVATION_MISMATCH" in forged_report.reason_codes

    downgrade = copy.deepcopy(record)
    body = downgrade["account_configuration"]["body"]
    body["schema"] = SCHEMA_V6
    body["digest"] = account_config._body_digest(body)
    downgrade["account_configuration"]["schema"] = SCHEMA_V6
    downgrade["account_configuration"]["digest"] = body["digest"]
    _reseal(downgrade)
    with pytest.raises(PaperRuntimeQualificationError) as excinfo:
        _preset_report(host, downgrade)
    assert excinfo.value.code == "ACCOUNT_CONFIG_FILE_INVALID"

    # The untouched record still carries the real owner's denials, never a
    # fabricated ADMISSIBLE state.
    report = _preset_report(host, record)
    _assert_preset_rows_admitted(report)
    assert _base_body(host) == base
