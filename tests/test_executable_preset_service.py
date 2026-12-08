from __future__ import annotations

import copy
import json

import pytest

import aq_next.paper_account_config as account_config
import aq_next.paper_application as paper_application_module
import aq_next.paper_runtime_qualification as runtime_qualification_module
import aq_next.paper_runtime_resources as runtime_resources_module
from aq_next.contracts import digest
from aq_next.paper_presets import PaperPresetError, PaperPresetService
from aq_next.paper_runtime_qualification import PaperPresetQualificationReport
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore

import test_paper_account_config_v6_static as config6_fixture
from test_paper_application_config6_static_open import _make_account


@pytest.fixture
def preset_host(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise runtime_resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(runtime_resources_module, "WindowsNtpClock", unavailable_clock)
    original_open = paper_application_module.open_assembled_paper_application

    def open_without_workers(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application", open_without_workers,
    )
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "executable-preset-service-profile", explicit_grant=True,
    )
    bootstrap.open_paper_application(command_key="preset-service-open")
    bootstrap.bind_execution_policy(command_key="preset-service-policy-bind")
    workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
    service = PaperPresetService(
        application=bootstrap.paper_application, workspace=workspace,
    )
    try:
        yield profile, lease, bootstrap, body, workspace, service
    finally:
        bootstrap.close()
        lease.close()


@pytest.fixture
def qualified_preset_host(tmp_path, monkeypatch):
    from test_paper_application import _Clock

    monkeypatch.setattr(_Clock, "value", "2026-10-05T10:00:00+08:00")
    profile, lease, setup_bootstrap, body = _make_account(
        tmp_path, monkeypatch, "executable-preset-qualified-profile", explicit_grant=True,
    )
    setup_bootstrap.close()

    class ControlledTrustedClock(_Clock):
        provider_id = "CONTROLLED_TEST_CLOCK"

    monkeypatch.setattr(
        runtime_resources_module,
        "WindowsNtpClock",
        lambda **_kwargs: ControlledTrustedClock(),
    )
    original_open = paper_application_module.open_assembled_paper_application

    def open_without_worker(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application", open_without_worker,
    )
    bootstrap = create_bootstrap_application(profile, lease)
    try:
        bootstrap.open_paper_application(command_key="preset-qualified-open")
        bootstrap.bind_execution_policy(command_key="preset-qualified-policy-bind")
        application = bootstrap.paper_application
        assert application is not None
        resources = bootstrap._paper_resources
        qualification_owner = resources._runtime_qualification_owner
        rows = (runtime_qualification_module._verified(
            "controlled.preset_activation", {"scope": "SYNTHETIC_SERVICE_OWNER"},
        ),)
        monkeypatch.setattr(qualification_owner, "_collect", lambda **_kwargs: rows)
        qualification_owner._generation = 1
        capability = runtime_qualification_module.PaperRuntimeQualifiedCapability(
            owner=qualification_owner,
            lease=lease,
            generation=qualification_owner._generation,
            binding_digest=qualification_owner._binding_digest(
                json.loads(qualification_owner._configuration_json),
            ),
            evidence_digest=digest([row.as_dict() for row in rows]),
            _token=runtime_qualification_module._CAPABILITY_TOKEN,
        )
        qualification_owner._published = capability
        monkeypatch.setattr(qualification_owner, "publish", lambda **_kwargs: capability)
        assert application.qualify_runtime()["state"] == "QUALIFIED"
        assert application.status()["status"] == "READY"
        bootstrap.control_paper_application(
            command_key="preset-qualified-resume", action="RESUME",
        )
        workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        service = PaperPresetService(application=application, workspace=workspace)
        application.bind_preset_service(service)
        yield profile, lease, bootstrap, body, workspace, service
    finally:
        bootstrap.close()
        lease.close()


@pytest.fixture
def qualified_all_market_preset_host(tmp_path, monkeypatch):
    import hashlib
    from importlib import import_module

    from test_paper_application import _Clock

    monkeypatch.setattr(_Clock, "value", "2026-10-05T10:00:00+08:00")
    account_open_fixture = import_module(_make_account.__module__)

    def derive_all_market(*, account_id, initial_cash):
        minimal = config6_fixture._minimal6(account_id=account_id)
        symbols = list(minimal["symbols"])
        minimal.update({
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "catalog_binding": {
                "schema": "AQN-SH-SZ-A-DIRECTORY/1",
                "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
                "market": "SH_SZ_A",
                "observed_at": "2026-10-05T01:59:59Z",
                "catalog_digest": hashlib.sha256(
                    b"controlled-executable-preset-all-market"
                ).hexdigest(),
                "symbols_digest": account_config._symbols_digest(symbols),
                "reported_total": len(symbols),
                "retrieved_count": len(symbols),
                "eligible_count": len(symbols),
            },
        })
        return account_config.derive_account_request(
            minimal, account_id=account_id, initial_cash=initial_cash,
        )

    monkeypatch.setattr(account_open_fixture, "_derive6", derive_all_market)
    profile, lease, setup_bootstrap, body = _make_account(
        tmp_path, monkeypatch, "executable-preset-all-market-profile", explicit_grant=True,
    )
    assert body["universe_mode"] == "ALL_MARKET"
    assert body["research_mode"] == "LAYERED"
    assert body["research_interval_minutes"] == 15
    assert body["market_observation_interval_seconds"] == 60
    setup_bootstrap.close()

    class ControlledTrustedClock(_Clock):
        provider_id = "CONTROLLED_TEST_CLOCK"

    monkeypatch.setattr(
        runtime_resources_module,
        "WindowsNtpClock",
        lambda **_kwargs: ControlledTrustedClock(),
    )
    original_open = paper_application_module.open_assembled_paper_application

    def open_without_worker(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application", open_without_worker,
    )
    bootstrap = create_bootstrap_application(profile, lease)
    try:
        bootstrap.open_paper_application(command_key="preset-all-market-qualified-open")
        bootstrap.bind_execution_policy(command_key="preset-all-market-policy-bind")
        application = bootstrap.paper_application
        assert application is not None
        resources = bootstrap._paper_resources
        qualification_owner = resources._runtime_qualification_owner
        rows = (runtime_qualification_module._verified(
            "controlled.preset_activation", {"scope": "SYNTHETIC_ALL_MARKET_PRESET"},
        ),)
        monkeypatch.setattr(qualification_owner, "_collect", lambda **_kwargs: rows)
        qualification_owner._generation = 1
        capability = runtime_qualification_module.PaperRuntimeQualifiedCapability(
            owner=qualification_owner,
            lease=lease,
            generation=qualification_owner._generation,
            binding_digest=qualification_owner._binding_digest(
                json.loads(qualification_owner._configuration_json),
            ),
            evidence_digest=digest([row.as_dict() for row in rows]),
            _token=runtime_qualification_module._CAPABILITY_TOKEN,
        )
        qualification_owner._published = capability
        monkeypatch.setattr(qualification_owner, "publish", lambda **_kwargs: capability)
        assert application.qualify_runtime()["state"] == "QUALIFIED"
        assert application.status()["status"] == "READY"
        bootstrap.control_paper_application(
            command_key="preset-all-market-qualified-resume", action="RESUME",
        )
        workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        service = PaperPresetService(application=application, workspace=workspace)
        application.bind_preset_service(service)
        yield profile, lease, bootstrap, body, workspace, service
    finally:
        bootstrap.close()
        lease.close()


def _configuration_body():
    minimal = config6_fixture._minimal6()
    request = account_config.derive_account_request(
        minimal,
        account_id=config6_fixture.ACCOUNT_ID,
        initial_cash="100000.00",
    )
    normalized = account_config._normalize_request(
        request,
        account_id=config6_fixture.ACCOUNT_ID,
        initial_cash="100000.00",
    )
    return account_config._build_body(command_key="preset-test-base", request=normalized)


def test_typed_config_derivation_preserves_identity_and_rejects_unknown_fields():
    base = _configuration_body()
    before = copy.deepcopy(base)

    derived = account_config.derive_executable_preset_configuration(
        base,
        {"exclude_symbols": ["000001.SZ"]},
        command_key="preset-test-edit",
    )

    assert derived["schema"] == base["schema"]
    assert derived["account_id"] == base["account_id"]
    assert derived["initial_cash"] == base["initial_cash"]
    assert derived["data_binding_id"] == base["data_binding_id"]
    assert derived["exclude_symbols"] == ["000001.SZ"]
    assert base == before

    risk_derived = account_config.derive_executable_preset_configuration(
        base,
        {"risk_envelope": {"max_position_lots": 3, "max_cash_fraction": "0.25"}},
        command_key="preset-test-risk-edit",
    )
    assert risk_derived["max_position_lots"] == 3
    assert risk_derived["max_cash_fraction"] == "0.25"
    assert risk_derived["policy_digest"] != base["policy_digest"]
    assert risk_derived["policy_id"] != base["policy_id"]
    assert (
        risk_derived["phase_execution_binding"]["execution_policy_digest"]
        == risk_derived["policy_digest"]
    )
    assert account_config._preset_policy_nonrisk_projection(
        base["execution_bundle"]["policy_manifest"]
    ) == account_config._preset_policy_nonrisk_projection(
        risk_derived["execution_bundle"]["policy_manifest"]
    )
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    target_policy = paper_default_policy_from_manifest(
        risk_derived["execution_bundle"]["policy_manifest"],
    )
    assert target_policy.policy_id == risk_derived["policy_id"]
    assert account_config.policy_binding_digest(target_policy.manifest()) == risk_derived["policy_digest"]
    assert account_config.validate_executable_preset_policy_binding(
        base, risk_derived,
    )["risk_changed"] is True

    same_risk = account_config.derive_executable_preset_configuration(
        base,
        {"risk_envelope": {"max_position_lots": 2, "max_cash_fraction": "0.3000"}},
        command_key="preset-test-same-risk-edit",
    )
    assert same_risk["policy_id"] == base["policy_id"]
    assert same_risk["policy_digest"] == base["policy_digest"]

    with pytest.raises(account_config.PaperAccountConfigError):
        account_config.derive_executable_preset_configuration(
            base, {"api_key": "must-not-be-accepted"}, command_key="preset-test-invalid",
        )
    with pytest.raises(account_config.PaperAccountConfigError):
        account_config.derive_executable_preset_configuration(
            base, {"risk_envelope": {"max_position_lots": True}},
            command_key="preset-test-bool-invalid",
        )
    with pytest.raises(account_config.PaperAccountConfigError) as forbidden_calendar:
        account_config.derive_executable_preset_configuration(
            base, {"calendar_id": "UNAPPROVED-CALENDAR"},
            command_key="preset-test-calendar-out-of-scope",
        )
    assert forbidden_calendar.value.code == "PAPER_PRESET_CHANGE_INVALID"


def test_service_archives_immutable_versions_and_reports_original_blockers(preset_host):
    profile, lease, bootstrap, _body, workspace, service = preset_host
    application = bootstrap.paper_application
    assert application is not None

    first = service.create({
        "command_key": "preset-service-create-1",
        "title": "Base candidate",
        "changes": {"exclude_symbols": ["000001.SZ"]},
    })
    second = service.create({
        "command_key": "preset-service-create-2",
        "title": "Edited candidate",
        "parent_preset_digest": first["preset_digest"],
        "changes": {"exclude_symbols": ["000001.SZ", "000002.SZ"]},
    })

    assert first["preset_version"] == 1
    assert second["preset_version"] == 2
    assert second["parent"]["preset_digest"] == first["preset_digest"]
    assert second["typed_configuration"]["exclude_symbols"] == ["000001.SZ", "000002.SZ"]
    assert second["field_diff"]["exclude_symbols"]["before"]["value"] == ["000001.SZ"]

    cold_workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
    cold_records = cold_workspace.list_executable_presets(expected_account_id=application.spec.account_id)
    assert [item["preset_digest"] for item in cold_records] == [
        first["preset_digest"], second["preset_digest"],
    ]
    assert cold_workspace.get_executable_preset(
        preset_id=first["preset_id"],
        expected_account_id=application.spec.account_id,
        preset_version=1,
        preset_digest=first["preset_digest"],
    )["preset"]["account_configuration"]["body"]["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/6"

    preview = service.preview_activation({"preset_digest": second["preset_digest"]})
    assert preview["state"] == "NOT_READY"
    assert preview["preview_ref"] is None
    assert preview["diff"]["exclude_symbols"]["after"]["value"] == [
        "000001.SZ", "000002.SZ",
    ]
    assert preview["qualification"]["broker_capability"] is False
    assert preview["qualification"]["live_capability"] is False
    assert preview["blockers"]

    events = cold_workspace.list_preset_events(
        preset_id=second["preset_id"], expected_account_id=application.spec.account_id,
    )
    assert any(item["event"]["event_type"] == "PRESET_EDITED" for item in events)
    assert any(item["event"]["event_type"] in {"QUALIFICATION_RECORDED", "PRESET_NOT_READY"} for item in events), (
        preview["blockers"], preview["qualification"], events,
    )

    projection = service.snapshot()
    assert len(projection["executable_presets"]) == 2
    assert projection["broker_capability"] is False
    assert projection["live_capability"] is False
    assert application._runtime_qualification_resources is not None


def test_service_requires_factory_issued_application_and_same_lease(preset_host):
    profile, lease, bootstrap, _body, workspace, _service = preset_host
    application = bootstrap.paper_application
    assert application is not None

    with pytest.raises(PaperPresetError) as invalid:
        PaperPresetService(application=object(), workspace=workspace)
    assert getattr(invalid.value, "code", None) == "PAPER_APPLICATION_NOT_FACTORY_ISSUED"

    other_profile = profile.parent / (profile.name + "-other")
    other_profile.mkdir()
    other_lease = ProfileLease.acquire(other_profile)
    try:
        other_workspace = StrategyWorkspaceStore(other_profile, profile_lease=other_lease)
        with pytest.raises(PaperPresetError) as mismatched:
            PaperPresetService(application=application, workspace=other_workspace)
        assert getattr(mismatched.value, "code", None) == "PAPER_PRESET_OWNER_BINDING_INVALID"
    finally:
        other_lease.close()


def test_activation_wires_only_previewed_target_and_replays_same_receipt(preset_host, monkeypatch):
    _profile, _lease, bootstrap, _body, workspace, service = preset_host
    application = bootstrap.paper_application
    assert application is not None
    resources = application._runtime_qualification_resources
    assert resources is not None
    created = service.create({
        "command_key": "preset-service-activation-create",
        "title": "Controlled activation candidate",
        "changes": {"exclude_symbols": ["000001.SZ"]},
    })
    stored = workspace.get_executable_preset(
        preset_id=created["preset_id"],
        expected_account_id=application.spec.account_id,
        preset_digest=created["preset_digest"],
    )["preset"]
    configuration_digest = stored["account_configuration"]["digest"]
    evidence_digest = "a" * 64
    qualification = PaperPresetQualificationReport(
        state="ADMISSIBLE",
        account_id=application.spec.account_id,
        preset_id=created["preset_id"],
        preset_version=created["preset_version"],
        preset_digest=created["preset_digest"],
        configuration_digest=configuration_digest,
        policy_digest=stored["account_configuration"]["body"]["policy_digest"],
        runtime_binding_digest="b" * 64,
        runtime_generation=1,
        evidence_digest=evidence_digest,
        dependencies=(),
    )
    target = {
        "expected_head": {"sequence": 7, "digest": "sha256:" + "c" * 64},
        "task_key": "paper-task-controlled-next-slot",
        "scheduled_for": "2026-10-16T10:00:00+08:00",
        "schedule_id": stored["account_configuration"]["body"]["schedule_id"],
        "manifest_version": 1,
        "manifest_digest": "sha256:" + "d" * 64,
    }
    monkeypatch.setattr(
        type(resources), "inspect_preset_qualification",
        lambda self, **_kwargs: qualification,
    )
    monkeypatch.setattr(
        type(application), "inspect_preset_activation_target", lambda self: target,
        raising=False,
    )
    calls = []
    receipts = {}

    def reserve(self, **kwargs):
        calls.append(kwargs)
        receipt = {
            "schema_id": "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1",
            "task_key": target["task_key"],
            "scheduled_for": target["scheduled_for"],
            "schedule_id": target["schedule_id"],
            "manifest_version": target["manifest_version"],
            "manifest_digest": target["manifest_digest"],
            "activation_generation": 1,
            "preset_ref": {"preset_id": created["preset_id"], "version": created["preset_version"]},
            "preset_digest": created["preset_digest"],
            "configuration_digest": "sha256:" + configuration_digest,
            "qualification_report_digest": "sha256:" + evidence_digest,
            "request_digest": kwargs["request_digest"],
        }
        receipts[kwargs["command_key"]] = receipt
        return receipt

    monkeypatch.setattr(type(application), "reserve_preset_activation", reserve)
    monkeypatch.setattr(
        type(application), "preset_activation_receipt",
        lambda self, command_key: receipts.get(command_key), raising=False,
    )
    preview = service.preview_activation({"preset_digest": created["preset_digest"]})
    assert preview["state"] == "PREVIEW_AVAILABLE"
    assert preview["preview_ref"]

    activation_request = {
        "command_key": "preset-service-activation-confirm",
        "preview_ref": preview["preview_ref"],
    }
    try:
        receipt = service.activate(activation_request)
    except PaperPresetError as exc:
        pytest.fail(f"activation adapter failed: {exc.code} {exc.details}")
    assert receipt["task_key"] == target["task_key"]
    assert calls[0]["expected_head"] == target["expected_head"]
    assert calls[0]["expected_task_key"] == target["task_key"]
    assert calls[0]["preset_ref"] == {
        "preset_id": created["preset_id"], "version": created["preset_version"],
    }
    assert calls[0]["configuration_digest"] == "sha256:" + configuration_digest
    assert service.activate(activation_request) == receipt
    assert len(calls) == 1

    stale = service.preview_activation({"preset_digest": created["preset_digest"]})
    with pytest.raises(PaperPresetError) as conflict:
        service.activate({
            "command_key": activation_request["command_key"],
            "preview_ref": stale["preview_ref"],
        })
    assert conflict.value.code == "PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT"

    events = workspace.list_preset_events(
        preset_id=created["preset_id"], expected_account_id=application.spec.account_id,
    )
    receipt_events = [item["event"] for item in events if item["event"]["event_type"] == "ACTIVATION_RECEIPT"]
    assert len(receipt_events) == 1
    assert receipt_events[0]["details"]["effective_task_key"] == target["task_key"]
    assert receipt_events[0]["details"]["receipt"] == receipt


def _create_admissible_controlled_preset(service):
    created = service.create({
        "command_key": "preset-real-owner-create",
        "title": "Controlled owner activation",
        "changes": {"research_universe_max": 1},
    })
    preview = service.preview_activation({"preset_digest": created["preset_digest"]})
    assert preview["state"] == "PREVIEW_AVAILABLE", preview
    assert preview["blockers"] == []
    return created, preview


def test_all_market_risk_and_cadence_edits_rederive_through_preset_preview(
    qualified_all_market_preset_host,
):
    _profile, _lease, _bootstrap, base, _workspace, service = qualified_all_market_preset_host
    risk = service.create({
        "command_key": "all-market-risk-preset-v1",
        "title": "Risk envelope edit",
        "changes": {
            "risk_envelope": {
                "max_position_lots": 3,
                "max_cash_fraction": "0.25",
            },
        },
    })
    risk_record = service._get_record(risk["preset_digest"])
    risk_body = risk_record["account_configuration"]["body"]
    assert risk_body["policy_id"] != base["policy_id"]
    assert risk_body["policy_digest"] == account_config.policy_binding_digest(
        risk_body["execution_bundle"]["policy_manifest"],
    )
    risk_preview = service.preview_activation({"preset_digest": risk["preset_digest"]})
    assert risk_preview["state"] == "PREVIEW_AVAILABLE"
    assert risk_preview["blockers"] == []
    assert risk_preview["qualification"]["state"] == "ADMISSIBLE"
    assert risk_preview["qualification"]["policy_digest"] == risk_body["policy_digest"]

    cadence = service.create({
        "command_key": "all-market-cadence-preset-v2",
        "title": "Cadence edit",
        "parent_preset_digest": risk["preset_digest"],
        "changes": {
            "research_interval_minutes": 30,
            "market_observation_interval_seconds": 90,
        },
    })
    cadence_record = service._get_record(cadence["preset_digest"])
    cadence_body = cadence_record["account_configuration"]["body"]
    assert cadence_body["research_interval_minutes"] == 30
    assert cadence_body["market_observation_interval_seconds"] == 90
    assert cadence_body["schedule_version"] == base["schedule_version"] + 1
    assert cadence_body["schedule"]["version"] == cadence_body["schedule_version"]
    assert cadence_body["schedule"]["run_times"] != base["schedule"]["run_times"]
    assert cadence_body["policy_id"] == risk_body["policy_id"]
    assert cadence_body["policy_digest"] == risk_body["policy_digest"]
    cadence_preview = service.preview_activation({"preset_digest": cadence["preset_digest"]})
    assert cadence_preview["state"] == "PREVIEW_AVAILABLE"
    assert cadence_preview["blockers"] == []
    assert cadence_preview["qualification"]["state"] == "ADMISSIBLE"
    assert cadence_preview["qualification"]["policy_digest"] == cadence_body["policy_digest"]

    second_risk = service.create({
        "command_key": "all-market-risk-preset-v3",
        "title": "Second risk edit",
        "parent_preset_digest": cadence["preset_digest"],
        "changes": {"risk_envelope": {"max_position_lots": 4}},
    })
    second_risk_record = service._get_record(second_risk["preset_digest"])
    second_risk_body = second_risk_record["account_configuration"]["body"]
    assert second_risk_body["policy_id"] != cadence_body["policy_id"]
    assert account_config.validate_executable_preset_policy_binding(
        cadence_body, second_risk_body,
    )["risk_changed"] is True
    second_risk_preview = service.preview_activation({
        "preset_digest": second_risk["preset_digest"],
    })
    assert second_risk_preview["state"] == "PREVIEW_AVAILABLE"
    assert second_risk_preview["blockers"] == []
    assert second_risk_preview["qualification"]["state"] == "ADMISSIBLE"
    assert second_risk_preview["qualification"]["policy_digest"] == second_risk_body["policy_digest"]


def test_preset_owner_rejects_rehashed_forbidden_calendar_change(
    qualified_all_market_preset_host,
):
    from aq_next.paper_profile import calendar_binding_digest

    _profile, lease, bootstrap, _base, _workspace, service = qualified_all_market_preset_host
    created = service.create({
        "command_key": "all-market-calendar-guard-preset",
        "title": "Risk candidate",
        "changes": {"risk_envelope": {"max_position_lots": 3}},
    })
    forged = service._get_record(created["preset_digest"])
    body = forged["account_configuration"]["body"]
    alternate_calendar = "UNAPPROVED-PRESET-CALENDAR"
    body["calendar_id"] = alternate_calendar
    body["schedule"]["calendar_id"] = alternate_calendar
    body["calendar_digest"] = calendar_binding_digest(
        alternate_calendar, tuple(body["schedule"]["trading_days"]),
    )
    body["digest"] = account_config._body_digest(body)
    forged["account_configuration"]["digest"] = body["digest"]
    unsigned = {field: forged[field] for field in account_config._EXECUTABLE_PRESET_DIGEST_FIELDS}
    forged["preset_digest"] = account_config.executable_preset_digest(unsigned)

    application = bootstrap.paper_application
    assert application is not None
    owner = bootstrap._paper_resources._runtime_qualification_owner
    report = owner.inspect_preset(
        resources=bootstrap._paper_resources,
        application=application,
        profile_lease=lease,
        execution_policy=application._spec.policy,
        preset_record=forged,
    )
    assert report.state == "NOT_READY"
    assert "PAPER_PRESET_CONFIGURATION_DERIVATION_MISMATCH" in report.reason_codes


def test_config6_recovery_rejects_unproven_appended_policy_binding(
    qualified_all_market_preset_host,
):
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

    profile, lease, bootstrap, base, _workspace, _service = qualified_all_market_preset_host
    application = bootstrap.paper_application
    assert application is not None
    target = account_config.derive_executable_preset_configuration(
        base,
        {"risk_envelope": {"max_position_lots": 4}},
        command_key="unarchived-recovery-policy",
    )
    target_policy = paper_default_policy_from_manifest(
        target["execution_bundle"]["policy_manifest"],
    )
    assert target_policy.policy_id != base["policy_id"]
    application._bind_preset_execution_policy(
        target_policy,
        command_key="unproven-extra-policy-binding",
        calendar_id=base["calendar_id"],
        calendar_days=tuple(base["schedule"]["trading_days"]),
    )
    request_fields = (
        account_config._REQUEST_FIELDS
        | account_config._OPTIONAL_FIELDS
        | account_config._CONFIG_V4_FIELDS
        | account_config._CONFIG_V5_FIELDS
        | account_config._CONFIG_V6_FIELDS
    )
    request = account_config._normalize_request(
        {field: base[field] for field in request_fields if field in base},
        account_id=base["account_id"],
        initial_cash=base["initial_cash"],
    )
    with pytest.raises(account_config.PaperAccountConfigError) as rejected:
        account_config._validate_config6_ledger_binding(
            profile, request, profile_lease=lease,
        )
    assert rejected.value.code == "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID"


def test_real_application_scheduler_and_workspace_archive_exact_receipt(qualified_preset_host):
    _profile, _lease, _bootstrap, _body, workspace, service = qualified_preset_host
    application = service._application
    before = application._runtime._ledger.snapshot()
    created, preview = _create_admissible_controlled_preset(service)
    token = preview["preview_ref"]

    events = workspace.list_preset_events(
        preset_id=created["preset_id"], expected_account_id=application.spec.account_id,
    )
    qualification_events = [
        item["event"] for item in events
        if item["event"]["event_type"] == "QUALIFICATION_RECORDED"
    ]
    assert qualification_events
    qualification = qualification_events[-1]["details"]
    assert qualification["reason_codes"] == []
    assert "broker_capability" not in qualification["report"]
    assert "live_capability" not in qualification["report"]

    request = {"command_key": "preset-real-owner-activate", "preview_ref": token}
    receipt = service.activate(request)
    assert receipt["schema_id"] == "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1"
    assert service.activate(request) == receipt
    authoritative = application.preset_activation_receipt(request["command_key"])
    assert {key: authoritative[key] for key in receipt} == receipt

    archived = workspace.list_preset_events(
        preset_id=created["preset_id"], expected_account_id=application.spec.account_id,
    )
    receipt_events = [
        item["event"] for item in archived
        if item["event"]["event_type"] == "ACTIVATION_RECEIPT"
    ]
    assert len(receipt_events) == 1
    assert receipt_events[0]["details"]["receipt"] == receipt
    assert token not in json.dumps(receipt_events[0], sort_keys=True)
    assert application._runtime._ledger.snapshot() == before


def test_snapshot_reconciles_same_preset_id_multi_version_activation_after_cold_reopen(
    qualified_preset_host, monkeypatch,
):
    profile, lease, bootstrap, _body, workspace, service = qualified_preset_host
    application = service._application
    first = service.create({
        "command_key": "preset-multiversion-v1-create",
        "title": "Multi-version base",
        "changes": {"research_universe_max": 1},
    })
    second = service.create({
        "command_key": "preset-multiversion-v2-create",
        "title": "Multi-version widened",
        "parent_preset_digest": first["preset_digest"],
        "changes": {"research_universe_max": 2},
    })
    assert second["preset_id"] == first["preset_id"]
    assert (first["preset_version"], second["preset_version"]) == (1, 2)

    preview = service.preview_activation({"preset_digest": second["preset_digest"]})
    assert preview["state"] == "PREVIEW_AVAILABLE", preview
    receipt = service.activate({
        "command_key": "preset-multiversion-v2-activate",
        "preview_ref": preview["preview_ref"],
    })
    assert receipt["preset_ref"] == {"preset_id": first["preset_id"], "version": 2}

    original_list = workspace.list_preset_events
    live_calls = []

    def count_live_event_reads(**kwargs):
        live_calls.append(kwargs)
        return original_list(**kwargs)

    monkeypatch.setattr(workspace, "list_preset_events", count_live_event_reads)
    live_snapshot = service.snapshot()
    assert live_calls == [{
        "preset_id": first["preset_id"],
        "expected_account_id": application.spec.account_id,
    }]
    assert "PAPER_PRESET_ACTIVATION_ARCHIVE_INVALID" not in live_snapshot["blockers"]
    assert live_snapshot["activation"]["pending_reference"]["preset_ref"] == receipt["preset_ref"]

    bootstrap.close()
    cold_bootstrap = create_bootstrap_application(profile, lease)
    try:
        cold_bootstrap.open_paper_application(command_key="preset-multiversion-cold-open")
        cold_application = cold_bootstrap.paper_application
        assert cold_application is not None
        cold_workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        cold_service = PaperPresetService(
            application=cold_application, workspace=cold_workspace,
        )
        cold_records = cold_workspace.list_executable_presets(
            expected_account_id=cold_application.spec.account_id,
        )
        cold_original_list = cold_workspace.list_preset_events
        duplicate_calls = []

        def duplicate_receipt_once(**kwargs):
            duplicate_calls.append(kwargs)
            events = cold_original_list(**kwargs)
            receipt_events = [
                item for item in events
                if item.get("event", {}).get("event_type") == "ACTIVATION_RECEIPT"
            ]
            return [*events, *receipt_events[:1]]

        monkeypatch.setattr(cold_workspace, "list_preset_events", duplicate_receipt_once)
        archived_receipts, archive_blockers = cold_service._archived_activation_receipts(
            cold_records,
        )
        assert duplicate_calls == [{
            "preset_id": first["preset_id"],
            "expected_account_id": cold_application.spec.account_id,
        }]
        assert archive_blockers == []
        assert archived_receipts == [receipt]

        duplicate_calls.clear()
        cold_snapshot = cold_service.snapshot()
        assert duplicate_calls == [{
            "preset_id": first["preset_id"],
            "expected_account_id": cold_application.spec.account_id,
        }]
        assert "PAPER_PRESET_ACTIVATION_ARCHIVE_INVALID" not in cold_snapshot["blockers"]
        assert cold_snapshot["activation"]["pending_reference"]["preset_ref"] == receipt["preset_ref"]

        def tamper_v2_event_digest(**kwargs):
            events = cold_original_list(**kwargs)
            tampered = copy.deepcopy(events)
            for item in tampered:
                event = item.get("event") if isinstance(item, dict) else None
                if (
                    isinstance(event, dict)
                    and event.get("event_type") == "ACTIVATION_RECEIPT"
                    and event.get("preset_version") == 2
                ):
                    event["preset_digest"] = "f" * 64
            return tampered

        monkeypatch.setattr(cold_workspace, "list_preset_events", tamper_v2_event_digest)
        tampered_snapshot = cold_service.snapshot()
        assert "PAPER_PRESET_ACTIVATION_ARCHIVE_INVALID" in tampered_snapshot["blockers"]
    finally:
        cold_bootstrap.close()


def test_scheduler_commit_archive_failure_recovers_after_cold_application_reopen(
    qualified_preset_host, monkeypatch,
):
    profile, lease, bootstrap, _body, workspace, service = qualified_preset_host
    application = service._application
    created, preview = _create_admissible_controlled_preset(service)
    request = {
        "command_key": "preset-real-owner-archive-recovery",
        "preview_ref": preview["preview_ref"],
    }
    ledger_before = application._runtime._ledger.snapshot()
    original_append = workspace.append_preset_event
    injected = {"failed": False}

    def fail_activation_archive(**kwargs):
        event = kwargs.get("event")
        if (
            isinstance(event, dict)
            and event.get("event_type") == "ACTIVATION_RECEIPT"
            and not injected["failed"]
        ):
            injected["failed"] = True
            raise RuntimeError("controlled Workspace archive interruption")
        return original_append(**kwargs)

    monkeypatch.setattr(workspace, "append_preset_event", fail_activation_archive)
    with pytest.raises(PaperPresetError) as incomplete:
        service.activate(request)
    assert injected["failed"] is True
    assert incomplete.value.code == "PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE"
    scheduler_receipt = application.preset_activation_receipt(request["command_key"])
    assert scheduler_receipt is not None
    assert application._runtime._ledger.snapshot() == ledger_before
    assert not any(
        item["event"]["event_type"] == "ACTIVATION_RECEIPT"
        for item in workspace.list_preset_events(
            preset_id=created["preset_id"],
            expected_account_id=application.spec.account_id,
        )
    )

    bootstrap.close()
    cold_bootstrap = create_bootstrap_application(profile, lease)
    try:
        cold_bootstrap.open_paper_application(command_key="preset-recovery-cold-open")
        cold_application = cold_bootstrap.paper_application
        assert cold_application is not None
        cold_workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        cold_service = PaperPresetService(
            application=cold_application, workspace=cold_workspace,
        )
        recovered = cold_service.activate(request)
        assert recovered == {
            key: scheduler_receipt[key]
            for key in _activation_receipt_field_names()
        }
        assert cold_application.preset_activation_receipt(request["command_key"])["request_digest"] == recovered["request_digest"]

        cold_events = cold_workspace.list_preset_events(
            preset_id=created["preset_id"],
            expected_account_id=cold_application.spec.account_id,
        )
        receipt_events = [
            item["event"] for item in cold_events
            if item["event"]["event_type"] == "ACTIVATION_RECEIPT"
        ]
        assert len(receipt_events) == 1
        assert receipt_events[0]["details"]["receipt"] == recovered
        snapshot = cold_service.snapshot()
        assert snapshot["activation"]["pending_reference"]["preset_digest"] == created["preset_digest"]
        with pytest.raises(PaperPresetError) as conflict:
            cold_service.activate({
                "command_key": request["command_key"],
                "preview_ref": "changed-preview-request-body-000000000000",
            })
        assert conflict.value.code == "PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT"
        assert cold_application._runtime._ledger.snapshot() == ledger_before
    finally:
        cold_bootstrap.close()


def test_consumed_reservation_archive_failure_recovers_from_cold_snapshot(
    qualified_preset_host, monkeypatch,
):
    profile, lease, bootstrap, _body, workspace, service = qualified_preset_host
    application = service._application
    created, preview = _create_admissible_controlled_preset(service)
    request = {
        "command_key": "preset-real-owner-consumed-archive-recovery",
        "preview_ref": preview["preview_ref"],
    }
    ledger_before = application._runtime._ledger.snapshot()
    original_append = workspace.append_preset_event
    injected = {"failed": False}

    def fail_activation_archive(**kwargs):
        event = kwargs.get("event")
        if (
            isinstance(event, dict)
            and event.get("event_type") == "ACTIVATION_RECEIPT"
            and not injected["failed"]
        ):
            injected["failed"] = True
            raise RuntimeError("controlled Workspace archive interruption")
        return original_append(**kwargs)

    monkeypatch.setattr(workspace, "append_preset_event", fail_activation_archive)
    with pytest.raises(PaperPresetError) as incomplete:
        service.activate(request)
    assert injected["failed"] is True
    assert incomplete.value.code == "PAPER_PRESET_ACTIVATION_ARCHIVE_INCOMPLETE"

    from aq_next.paper_scheduler import BoundedClock

    reading = application._runtime._ledger.clock()
    clock = BoundedClock(
        lower=reading.lower, upper=reading.upper, origin=reading.origin,
        trusted=application.spec.trusted_clock_ready,
    )
    runner_calls = []

    def controlled_runner(task):
        runner_calls.append(task.task_key)
        return {"research": "HOLD", "task_key": task.task_key}

    monkeypatch.setattr(application._scheduler, "_runner", controlled_runner)
    consumed = application._scheduler.tick(clock)
    assert consumed["status"] == "SUCCEEDED", consumed
    assert runner_calls == [consumed["task_key"]]
    active_reference = application.preset_activation_snapshot()["active_reference"]
    assert active_reference["command_key"] == request["command_key"]
    active_receipt = application.preset_activation_receipt(request["command_key"])
    assert active_receipt["state"] == "ACTIVE"
    assert active_receipt["consumed_task_key"] == consumed["task_key"]
    assert application._runtime._ledger.snapshot() == ledger_before

    bootstrap.close()
    cold_bootstrap = create_bootstrap_application(profile, lease)
    try:
        cold_bootstrap.open_paper_application(command_key="preset-consumed-cold-open")
        cold_application = cold_bootstrap.paper_application
        assert cold_application is not None
        assert cold_application._auto_tick is False
        cold_workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        cold_service = PaperPresetService(
            application=cold_application, workspace=cold_workspace,
        )
        scheduler_before = cold_application._scheduler.status()
        receipt_lookups = []
        original_receipt_lookup = cold_application.preset_activation_receipt

        def record_receipt_lookup(command_key):
            receipt_lookups.append(command_key)
            return original_receipt_lookup(command_key)

        monkeypatch.setattr(
            cold_application, "preset_activation_receipt", record_receipt_lookup,
        )

        recovered_view = cold_service.snapshot()

        assert receipt_lookups == [request["command_key"]]
        active = recovered_view["activation"]["active_reference"]
        assert active["command_key"] == request["command_key"]
        assert active["preset_digest"] == created["preset_digest"]
        assert recovered_view["activation"]["pending_reference"] is None
        assert "PAPER_PRESET_ACTIVATION_ARCHIVE_UNRECONCILED" not in recovered_view["blockers"]
        cold_events = cold_workspace.list_preset_events(
            preset_id=created["preset_id"],
            expected_account_id=cold_application.spec.account_id,
        )
        receipt_events = [
            item["event"] for item in cold_events
            if item["event"]["event_type"] == "ACTIVATION_RECEIPT"
        ]
        assert len(receipt_events) == 1
        recovered_receipt = receipt_events[0]["details"]["receipt"]
        assert recovered_receipt == {
            key: active_receipt[key] for key in _activation_receipt_field_names()
        }
        assert recovered_receipt["task_key"] == consumed["task_key"]
        assert preview["preview_ref"] not in json.dumps(receipt_events[0], sort_keys=True)
        assert cold_application.preset_activation_receipt(request["command_key"])["state"] == "ACTIVE"
        with pytest.raises(PaperPresetError) as conflict:
            cold_service.activate({
                "command_key": request["command_key"],
                "preview_ref": "changed-preview-request-body-000000000000",
            })
        assert conflict.value.code == "PAPER_PRESET_ACTIVATION_COMMAND_KEY_CONFLICT"
        assert cold_application._scheduler.status() == scheduler_before
        assert cold_application._runtime._ledger.snapshot() == ledger_before
    finally:
        cold_bootstrap.close()


def test_all_market_resolver_applies_bound_scope_override_without_losing_t1_risk(
    monkeypatch,
):
    import hashlib
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    from aq_next.data.eastmoney_catalog import EastmoneyAshareDirectoryProvider
    from aq_next.execution.paper_default_policy import (
        paper_default_policy_from_config,
        paper_default_policy_with_phase_execution,
    )
    from aq_next.data.paper_phase_evidence import validate_phase_manifest_block
    from aq_next.paper_profile import policy_binding_digest
    from aq_next.paper_runtime_resources import AllMarketRuntimeScopeStatus
    from aq_next.paper_application import _resolve_task_research_scope
    from aq_next.persistence.ledger import ClockReading
    from aq_next.paper_scheduler import ScheduleManifest

    symbols = ["000001.SZ", "000002.SZ", "000003.SZ"]
    account_id = config6_fixture.ACCOUNT_ID
    initial_cash = "100000.00"
    minimal = config6_fixture._minimal6(account_id=account_id)
    source_id = config6_fixture.SOURCE_ID
    policy7 = paper_default_policy_from_config(
        policy_id="CONFIG6-PAPER-POLICY",
        known_at=f"{config6_fixture.TRADING_DAYS[0]}T00:00:00+08:00",
        instruments=tuple(symbols),
        lower="0.01", upper="100000.00", max_position_lots=2,
        max_cash_fraction="0.30",
        simulation_closeout_policy_id=(
            config6_fixture.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        ),
        quantity_contract_id=config6_fixture.A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=config6_fixture.PAPER_PARTIAL_FILL,
        capacity_policy_id=config6_fixture.PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=config6_fixture.ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=(source_id,),
    )
    phase = validate_phase_manifest_block(
        config6_fixture._phase_manifest("0.10"),
        expected_minute_source_ids=(source_id,),
        expected_minute_participation_rate="0.10",
    )
    policy = paper_default_policy_with_phase_execution(policy7, phase)
    manifest = policy.manifest()
    catalog_digest = hashlib.sha256(b"controlled-preset-scope-catalog").hexdigest()
    minimal.update({
        "symbols": symbols,
        "execution_bundle": {
            "schema": account_config.EXECUTION_BUNDLE_SCHEMA_V2,
            "policy_manifest": manifest,
        },
        "phase_execution_binding": {
            "schema": account_config.PHASE_CONSUMER_BINDING_SCHEMA,
            "consumer_contract_id": "AQN-PAPER-PHASE-CONTINUOUS-CONSUMER/1",
            "phase_evidence_contract_id": "AQN-PAPER-PHASE-EVIDENCE/1",
            "phase_id": "CONTINUOUS",
            "execution_policy_digest": policy_binding_digest(manifest),
            "phase_manifest_digest": phase.manifest_digest,
        },
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
        "catalog_binding": {
            "schema": "AQN-SH-SZ-A-DIRECTORY/1",
            "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
            "market": "SH_SZ_A",
            "observed_at": "2026-10-05T01:59:59Z",
            "catalog_digest": catalog_digest,
            "symbols_digest": account_config._symbols_digest(symbols),
            "reported_total": len(symbols),
            "retrieved_count": len(symbols),
            "eligible_count": len(symbols),
        },
        "research_universe_max": 1,
        "exclude_symbols": ["000001.SZ"],
    })
    request = account_config.derive_account_request(
        minimal, account_id=account_id, initial_cash=initial_cash,
    )
    normalized = account_config._normalize_request(
        request, account_id=account_id, initial_cash=initial_cash,
    )
    configuration = account_config._build_body(
        command_key="controlled-preset-scope-configuration", request=normalized,
    )
    schedule_body = configuration["schedule"]
    schedule = ScheduleManifest(
        schedule_id=schedule_body["schedule_id"],
        version=schedule_body["version"],
        calendar_id=schedule_body["calendar_id"],
        trading_days=tuple(schedule_body["trading_days"]),
        run_times=tuple(schedule_body["run_times"]),
        window_start=schedule_body["window_start"],
        window_end=schedule_body["window_end"],
        freeze_time=schedule_body["freeze_time"],
        max_lateness_seconds=schedule_body["max_lateness_seconds"],
        max_clock_uncertainty_seconds=schedule_body["max_clock_uncertainty_seconds"],
        timezone=schedule_body["timezone"],
        schema=schedule_body["schema"],
    ).validated()
    scheduled_for = f"{schedule.trading_days[0]}T{schedule.run_times[0]}+08:00"
    task_key = "controlled-preset-scope-task"
    binding = {
        "schema_id": "AQN-PAPER-PRESET-TASK-BINDING/1",
        "activation_command_key": "controlled-preset-scope-activation",
        "activation_task_key": task_key,
        "task_key": task_key,
        "schedule_id": schedule.schedule_id,
        "manifest_version": schedule.version,
        "scheduled_for": scheduled_for,
        "preset_ref": {"preset_id": "controlled-preset", "version": 2},
        "preset_digest": hashlib.sha256(b"controlled-preset").hexdigest(),
        "configuration_digest": configuration["digest"],
        "qualification_report_digest": hashlib.sha256(b"controlled-qualification").hexdigest(),
        "request_digest": hashlib.sha256(b"controlled-request").hexdigest(),
        "activation_generation": 1,
    }
    preset_activation = {
        "preset_digest": binding["preset_digest"],
        "configuration_digest": configuration["digest"],
        "configuration": configuration,
    }

    now = datetime(2026, 10, 5, 10, 0, tzinfo=timezone(timedelta(hours=8)))
    reading = ClockReading(
        lower=now,
        upper=now + timedelta(milliseconds=1),
        origin="CONTROLLED_PRESET_SCOPE_CLOCK",
    )
    raw_rows = [{
        "f12": symbol[:6], "f13": 0, "f14": f"Fixture {symbol}",
        "f2": "10.25", "f6": "1000", "f124": int(now.timestamp()),
    } for symbol in symbols]
    provider = EastmoneyAshareDirectoryProvider(
        fetch_page=lambda _params: {"data": {"total": len(raw_rows), "diff": raw_rows}},
        clock=lambda: now.astimezone(timezone.utc),
        page_size=100, max_symbols=10_000, monotonic=lambda: 1.0,
    )

    class ControlledGrantStore:
        @staticmethod
        def grant(_grant_id):
            return SimpleNamespace(max_output_tokens=4096)

    client = SimpleNamespace(
        _max_output_tokens=4096,
        _store=ControlledGrantStore(),
        _grant_id="controlled-scope-grant",
    )
    resolver = runtime_resources_module._AllMarketResearchScopeResolver(
        symbols=tuple(symbols),
        catalog_binding=configuration["catalog_binding"],
        quote_provider_factory=lambda: provider,
        clock=lambda: reading,
        model_client=client,
        research_universe_max=8,
        snapshot_ready=True,
    )
    resolver.bind_schedule(schedule)
    monkeypatch.setattr(
        resolver,
        "_cached_source_rights_status",
        lambda: AllMarketRuntimeScopeStatus(
            "READY", "CONTROLLED_TEST_SCOPE_RIGHTS", configuration["digest"],
            "controlled-resource-binding", "controlled-qualified-scope", "SOURCE",
        ),
    )
    assert resolver.observe_due(
        {"lots": [], "orders": {}}, reading=reading,
    )["status"] == "OBSERVED"
    assert resolver._token_cap()[3] == 8
    base_owner_state = (resolver._research_universe_max, resolver._exclude_symbols)
    qualification_owner_state = (
        resolver._scope_rights_generation,
        resolver._scope_rights_revocation_generation,
        resolver._scope_rights_capability,
        copy.deepcopy(resolver._scope_rights_context),
    )
    task = SimpleNamespace(
        task_key=task_key,
        scheduled_for=scheduled_for,
        preset_activation_binding=binding,
    )
    with pytest.raises(runtime_resources_module.PaperRuntimeResourceError) as missing_override:
        _resolve_task_research_scope(
            resolver, task, {"lots": [], "orders": {}}, preset_activation=None,
        )
    assert missing_override.value.code == "PAPER_PRESET_SCOPE_OVERRIDE_REQUIRED"

    tampered_configuration = copy.deepcopy(configuration)
    tampered_configuration["research_universe_max"] = 2
    with pytest.raises(runtime_resources_module.PaperRuntimeResourceError) as tampered_override:
        resolver(
            task,
            {"lots": [], "orders": {}},
            preset_activation={
                **preset_activation, "configuration": tampered_configuration,
            },
        )
    assert tampered_override.value.code == "PAPER_PRESET_SCOPE_OVERRIDE_CONFIGURATION_INVALID"

    selected, metadata = _resolve_task_research_scope(
        resolver,
        task,
        {"lots": [], "orders": {}},
        preset_activation=preset_activation,
    )
    assert selected == ("000002.SZ",)
    assert metadata["research_universe_max"] == 1
    assert metadata["deep_research_cap"] == 1
    assert metadata["fresh_candidate_queue_count"] == 2
    assert metadata["candidate_selected_count"] == 1
    assert "000001.SZ" not in selected
    assert metadata["preset_scope_override"]["configuration_digest"] == configuration["digest"]

    t1_selected, t1_metadata = _resolve_task_research_scope(
        resolver,
        task,
        {
            "lots": [{
                "instrument_id": "CN.SZ.000001", "quantity": 100,
                "sellable_date": "2026-10-06",
            }],
            "orders": {},
        },
        preset_activation=preset_activation,
    )
    assert t1_selected == ("000001.SZ",)
    assert t1_metadata["holding_risk_count"] == 1
    assert t1_metadata["holding_review_queue_count"] == 1
    assert t1_metadata["holding_review_selected_count"] == 1
    assert t1_metadata["research_universe_max"] == 1
    frozen_selected, frozen_metadata = _resolve_task_research_scope(
        resolver,
        task,
        {
            "lots": [{
                "instrument_id": "CN.SZ.000001",
                "quantity": 100,
                "sellable_quantity": 0,
                "frozen_quantity": 100,
                "sellable_date": "2026-10-06",
            }],
            "orders": {},
        },
        preset_activation=preset_activation,
    )
    assert frozen_selected == ("000001.SZ",)
    assert frozen_metadata["holding_risk_count"] == 1
    assert frozen_metadata["holding_review_queue_count"] == 1
    assert frozen_metadata["holding_review_selected_count"] == 1
    assert (resolver._research_universe_max, resolver._exclude_symbols) == base_owner_state
    assert (
        resolver._scope_rights_generation,
        resolver._scope_rights_revocation_generation,
        resolver._scope_rights_capability,
        resolver._scope_rights_context,
    ) == qualification_owner_state


def _activation_receipt_field_names():
    return (
        "schema_id", "task_key", "scheduled_for", "schedule_id",
        "manifest_version", "manifest_digest", "activation_generation",
        "preset_ref", "preset_digest", "configuration_digest",
        "qualification_report_digest", "request_digest",
    )


def test_observation_strategy_cannot_create_executable_preset(preset_host):
    _profile, _lease, bootstrap, body, workspace, service = preset_host
    account_id = body["account_id"]
    before = bootstrap.paper_application._runtime.read_ledger()
    presets = workspace.list_executable_presets(expected_account_id=account_id)
    with pytest.raises(PaperPresetError, match="PAPER_PRESET_OBSERVATION_STRATEGY_ONLY"):
        service.create({"command_key": "paper-preset-observation-only", "title": "Observation",
                        "changes": {"strategy_version": "market-only@1"}})
    assert workspace.list_executable_presets(expected_account_id=account_id) == presets
    assert bootstrap.paper_application._runtime.read_ledger() == before


def test_explicit_saved_version_can_bind_preset_without_changing_account_risk(preset_host):
    _profile, _lease, bootstrap, body, workspace, service = preset_host
    before = bootstrap.paper_application._runtime.read_ledger()
    saved = workspace.save_strategy(command_key="paper-preset-version-draft",
                                    title="Controlled strategy draft", content="Controlled version binding.")
    target_version = saved["version_id"]
    preset = service.create({"command_key": "paper-preset-version-binding", "title": "Version binding",
                             "changes": {"strategy_version": target_version}})
    stored = workspace.get_executable_preset(expected_account_id=body["account_id"],
                                             preset_digest=preset["preset_digest"])["preset"]
    target = stored["account_configuration"]["body"]
    assert preset["state"] == "DRAFT"
    assert target["strategy_version"] == target_version
    assert target["policy_id"] == body["policy_id"] and target["policy_digest"] == body["policy_digest"]
    assert bootstrap.paper_application._runtime.read_ledger() == before
