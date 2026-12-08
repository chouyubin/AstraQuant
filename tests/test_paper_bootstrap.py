from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import re
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from test_personal_team_run import original_personal_case

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_application import create_paper_application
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


CORE_FILES = (
    "model-budget.sqlite3",
    "paper.sqlite3",
    "jobs.sqlite3",
    "paper-session.sqlite3",
    "paper-scheduler.sqlite3",
    "paper-scheduler.anchor",
)


def test_personal_start_uses_original_admission_without_global_ready(original_personal_case):
    case = original_personal_case
    app, bootstrap = case.app, case.bootstrap
    app.control("personal-start-pause", "PAUSE")
    before = app._runtime.read_ledger()
    assert app.status()["status"] == "NOT_READY"
    result = bootstrap.start_paper_application(command_key="personal-original-start")
    assert result["status"] == "STARTED", result
    assert result["execution_mode"] == "PER_TASK_VALIDATION" and result["runtime_readiness"] == "NOT_READY"
    after = app._runtime.read_ledger()
    assert after["new_enabled"] is True and after["orders"] == before["orders"] and after["lots"] == before["lots"]
    assert app._scheduler.status()["plan_state"] == "ACTIVE"
    assert app.status()["status"] == "NOT_READY" and app._runtime_qualified_capability is None
    bootstrap.start_paper_application(command_key="personal-original-start")
    assert app._runtime.read_ledger() == after
    app.control("personal-start-pause-again", "PAUSE")
    paused = app._runtime.read_ledger()
    bootstrap.start_paper_application(command_key="personal-original-start")
    assert app._runtime.read_ledger() == paused and app._scheduler.status()["plan_state"] == "PAUSED"


def test_personal_active_projection_never_hides_unsafe_or_unknown_state():
    from copy import deepcopy
    from aq_next.paper_bootstrap import BootstrapApplication

    state = {
        "status": "NOT_READY", "reasons": ["PERSONAL_RESEARCH_SCOPE_PARTIAL"],
        "broker_capability": False, "live_capability": False,
        "runtime": {"mode": "PAPER", "ledger_capability": True,
                    "broker_capability": False, "live_capability": False,
                    "ledger": {"account_id": "controlled", "version": 2, "origin": "PAPER_DEFAULT",
                               "read_enabled": True, "new_enabled": True, "tail_enabled": True,
                               "hard_lock": False, "timing_pending": []}},
        "scheduler": {"plan_state": "ACTIVE", "process_state": "RUNNING"},
        "scheduler_worker": {"enabled": True, "running": True, "last_error": None},
        "personal_research_admission": {
            "schema": "AQN-PERSONAL-RESEARCH-CONTROL/1", "status": "ADMISSIBLE", "reason_codes": [],
            "resume_candidate": True, "requires_recheck": True, "execution_authority": False,
            "execution_mode": "PER_TASK_VALIDATION", "account_id": "controlled", "ledger_version": 2,
            "configuration_digest": "a" * 64, "intervention_epoch": 1,
        },
    }
    assert BootstrapApplication._is_safely_active(state)
    for path, value in ((["status"], "UNKNOWN"), (["runtime", "ledger", "hard_lock"], True),
                        (["runtime", "ledger", "new_enabled"], False),
                        (["scheduler", "plan_state"], "PAUSED"),
                        (["scheduler_worker", "last_error"], "OWNER_ERROR"),
                        (["personal_research_admission", "ledger_version"], 3),
                        (["personal_research_admission", "resume_candidate"], 1),
                        (["personal_research_admission", "account_id"], "foreign")):
        changed = deepcopy(state)
        target = changed
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value
        assert not BootstrapApplication._is_safely_active(changed), path


def _bootstrap(profile: Path):
    from aq_next.paper_bootstrap import create_bootstrap_application

    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        return create_bootstrap_application(profile, lease), lease
    except BaseException:
        lease.close()
        raise


def _workbench(bootstrap):
    """Return the factory-issued workbench that owns ``execute``.

    ``BootstrapApplication`` deliberately has no ``execute``: a caller must go
    through the workbench the factory issued for this exact application, which
    is also the object the HTTP handler drives.
    """
    from aq_next.paper_bootstrap import bootstrap_workbench_for

    return bootstrap_workbench_for(bootstrap)


def _paper_application_for_bootstrap_boundary(profile: Path, lease: ProfileLease):
    """Create a real, paused factory-issued app for a Bootstrap boundary spy."""
    from test_paper_application import _Clock, _spec, _write_profile_manifest

    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(
        BudgetGrant(
            "app-model@1", 1, "app-model-account", BudgetKind.MODEL,
            "USD", Decimal("20"), Decimal("1"), 20, 128,
        )
    )
    client = BudgetedModelClient(
        store=budget,
        grant_id="app-model@1",
        provider_config=LLMProviderConfig(
            "openai-compatible", "http://127.0.0.1:1/v1", "fixture-model", "fixture-model", 30, 0
        ),
        api_key="test-secret",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "APP_TEST_SERVER"
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
        opener=lambda *_args, **_kwargs: pytest.fail("provider call is outside this boundary test"),
    )
    clock = _Clock()
    spec = _spec()
    _write_profile_manifest(profile, spec)
    return create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _task: None,
    )


def _profile_file_hashes(profile: Path) -> dict[str, str]:
    import hashlib

    return {
        path.relative_to(profile).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in profile.rglob("*")
        if path.is_file() and path.name != ".aq-next-profile.lock"
    }


def _credit_policy_configuration():
    from dataclasses import asdict
    from test_credit_account_genesis import _policy

    return json.loads(json.dumps(asdict(_policy())))


def test_credit_policy_preview_is_read_only_and_keeps_capability_closed(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        configuration = _credit_policy_configuration()
        result = _workbench(bootstrap).execute(
            "validate_credit_policy", {"configuration": configuration}
        )
        from aq_next.execution.credit_contract import credit_policy_from_config

        policy = credit_policy_from_config(configuration)
        assert result == {
            "status": "VALIDATED_ONLY",
            "account_type": "PAPER_CREDIT",
            "policy_id": policy.policy_id,
            "policy_version": policy.policy_version,
            "policy_digest": policy.digest,
            "investor_category": policy.investor_category,
            "financing_limit": policy.financing_limit,
            "per_instrument_limit": policy.per_instrument_limit,
            "inventory_symbols": ["CN.SH.600000"],
            "eligibility_revision": policy.eligibility.evidence.revision,
            "market_rules_revision": policy.market_rules.revision,
            "equity_coverage_status": policy.equity_coverage.status,
            "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
            "execution_authority": False,
        }
        assert not any((profile / name).exists() for name in CORE_FILES)
    finally:
        bootstrap.close()
        lease.close()


def test_credit_policy_preview_rejects_invalid_margin_without_writing_state(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        configuration = _credit_policy_configuration()
        configuration["initial_short_margin_ratio"] = "0.90"
        with pytest.raises(BootstrapApplicationError) as failure:
            _workbench(bootstrap).execute(
                "validate_credit_policy", {"configuration": configuration}
            )
        assert failure.value.code == "CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR"
        assert not any((profile / name).exists() for name in CORE_FILES)
    finally:
        bootstrap.close()
        lease.close()


def test_model_inference_qualification_rejects_cold_open_and_invalid_payload(tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        monkeypatch.setattr(
            bootstrap, "open_paper_application",
            lambda **_kwargs: pytest.fail("qualification must not cold-open Paper"),
        )
        monkeypatch.setattr(
            bootstrap, "start_paper_application",
            lambda **_kwargs: pytest.fail("qualification must not start Paper"),
        )
        workbench = _workbench(bootstrap)
        with pytest.raises(BootstrapApplicationError) as invalid:
            workbench.execute(
                "qualify_model_inference",
                {"command_key": "probe-key", "profile": str(profile)},
            )
        assert invalid.value.code == "PAPER_INFERENCE_QUALIFICATION_REQUEST_INVALID"

        with pytest.raises(BootstrapApplicationError) as missing:
            workbench.execute(
                "qualify_model_inference", {"command_key": "probe-key"}
            )
        assert missing.value.code == "PAPER_APPLICATION_REQUIRED"

        with pytest.raises(BootstrapApplicationError) as invalid_key:
            bootstrap.qualify_model_inference(command_key="")
        assert invalid_key.value.code == "PAPER_INFERENCE_QUALIFICATION_COMMAND_KEY_INVALID"
        assert bootstrap.paper_application is None
        assert not any((profile / name).exists() for name in CORE_FILES)
    finally:
        bootstrap.close()
        lease.close()


def test_model_inference_qualification_routes_once_through_existing_app_boundary(
    tmp_path, monkeypatch,
):
    from aq_next.paper_application import PaperApplication
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    paper_application = _paper_application_for_bootstrap_boundary(profile, lease)
    bootstrap._paper_application = paper_application
    bootstrap._paper_resources = object()
    valid_report = {
        "schema": "AQN-PAPER-INFERENCE-QUALIFICATION-PROBE/1",
        "state": "NOT_READY",
        "task_id": "boundary-spy-task",
        "run_id": None,
        "reason_codes": ["BOUNDARY_SPY_ONLY"],
        "attempted_role_ids": [],
        "broker_capability": False,
        "live_capability": False,
    }
    reports = [valid_report, {**valid_report, "provider_output": "must be rejected"}]
    calls = []

    def boundary_spy(self, *, command_key):
        calls.append((self, command_key))
        return reports.pop(0)

    def forbidden(*_args, **_kwargs):
        pytest.fail("qualification route invoked a full status/start/publication path")

    monkeypatch.setattr(PaperApplication, "qualify_model_inference", boundary_spy, raising=False)
    monkeypatch.setattr(PaperApplication, "status", forbidden)
    monkeypatch.setattr(PaperApplication, "qualify_runtime", forbidden)
    monkeypatch.setattr(bootstrap, "open_paper_application", forbidden)
    monkeypatch.setattr(bootstrap, "start_paper_application", forbidden)
    monkeypatch.setattr(bootstrap, "bind_execution_policy", forbidden)
    monkeypatch.setattr(bootstrap, "control_paper_application", forbidden)

    try:
        workbench = _workbench(bootstrap)
        before = _profile_file_hashes(profile)
        result = workbench.execute(
            "qualify_model_inference", {"command_key": "opaque-probe-key"}
        )
        assert result is valid_report
        assert calls == [(paper_application, "opaque-probe-key")]
        assert _profile_file_hashes(profile) == before

        with pytest.raises(BootstrapApplicationError) as invalid_report:
            workbench.execute(
                "qualify_model_inference", {"command_key": "opaque-probe-key-2"}
            )
        assert invalid_report.value.code == "PAPER_INFERENCE_QUALIFICATION_REPORT_INVALID"
        assert calls == [
            (paper_application, "opaque-probe-key"),
            (paper_application, "opaque-probe-key-2"),
        ]
        assert _profile_file_hashes(profile) == before

        monkeypatch.setattr(PaperApplication, "qualify_model_inference", None, raising=False)
        with pytest.raises(BootstrapApplicationError) as unavailable:
            workbench.execute(
                "qualify_model_inference", {"command_key": "opaque-probe-key-3"}
            )
        assert unavailable.value.code == "PAPER_INFERENCE_QUALIFICATION_NOT_IMPLEMENTED"
        assert len(calls) == 2
        assert _profile_file_hashes(profile) == before
    finally:
        bootstrap.close()
        lease.close()


def _real_factory_dependencies(profile: Path):
    from test_paper_application import _Clock, _spec, _write_profile_manifest

    lease = ProfileLease.acquire(profile)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    grant = BudgetGrant(
        "app-model@1", 1, "app-model-account", BudgetKind.MODEL,
        "USD", Decimal("20"), Decimal("1"), 20, 128,
    )
    budget.register_grant(grant)
    client = BudgetedModelClient(
        store=budget,
        grant_id=grant.grant_id,
        provider_config=LLMProviderConfig(
            "openai-compatible", "http://127.0.0.1:1/v1", "fixture-model", "fixture-model", 30, 0
        ),
        api_key="test-secret",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "APP_TEST_SERVER"
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
        opener=lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("unused")),
    )
    clock = _Clock()
    spec = _spec()
    _write_profile_manifest(profile, spec)
    return lease, client, clock, spec


def test_first_start_close_leaves_no_financial_state_and_real_factory_can_create(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    assert bootstrap.status()["status"] == "NOT_READY"
    bootstrap.close()
    lease.close()
    assert not any((profile / name).exists() for name in CORE_FILES)

    real_lease, client, clock, spec = _real_factory_dependencies(profile)
    application = create_paper_application(
        profile_dir=profile,
        profile_lease=real_lease,
        spec=spec,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=real_lease),
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _task: None,
    )
    try:
        assert application.status()["mode"] == "PAPER"
    finally:
        application.close()
        real_lease.close()


def test_bootstrap_is_factory_issued_read_only_and_rejects_every_action(tmp_path):
    from aq_next.paper_bootstrap import (
        BootstrapApplication,
        BootstrapApplicationError,
        bootstrap_workbench_for,
        require_issued_bootstrap_application,
    )

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        state = bootstrap.status()
        assert state == {
            "status": "NOT_READY",
            "reasons": [
                "MODEL_CAPABILITY_NOT_READY",
                "REAL_DATA_NOT_READY",
                "TRUSTED_CLOCK_NOT_READY",
                "PAPER_POLICY_NOT_READY",
            ],
            "mode": "PAPER",
            "broker_capability": False,
            "live_capability": False,
            "profile_restore": {
                "marker_status": "ABSENT",
                "execution_blocked": False,
                "activation_authorized": False,
            },
            # No PaperApplication exists, so the persisted research decision has
            # to be projected from the Scheduler checkpoints (none here).
            "research_team": {
                "enabled": False,
                "role_spec_version": None,
                "readiness": None,
                "model_fallback": {
                    "schema": "AQN-PAPER-MODEL-FALLBACK-STATUS/1",
                    "status": "UNAVAILABLE",
                    "reason_code": "MODEL_FALLBACK_STATUS_UNAVAILABLE",
                },
                "news_followup": {"status": "NOT_CHECKED"},
                "limited_analysis": {"status": "NOT_CHECKED"},
                "source_refresh": {"status": "NOT_CHECKED"},
            },
        }
        workbench = bootstrap_workbench_for(bootstrap)
        assert workbench.status()["application"] == state
        assert workbench.status()["stage"] == "ACCOUNT_SETUP_NOT_READY"
        assert workbench.status()["account_setup"] == {
            "status": "NOT_INITIALIZED",
            "can_initialize": True,
            "account": None,
        }
        for action in ("research", "accept", "pause", "stop", "resume"):
            with pytest.raises(BootstrapApplicationError) as failure:
                workbench.execute(action, {})
            assert failure.value.code == "PAPER_BOOTSTRAP_NOT_READY"
        # A hand import is deliberately reachable before the Paper host opens --
        # it lands as IMPORTED_UNVERIFIED and never touches the ledger -- but the
        # import contract must still refuse a malformed request.  Asserting that
        # keeps the permission from being confused with "anything goes".
        with pytest.raises(ValueError, match="IMPORT_REQUEST_INVALID"):
            workbench.execute("import", {})
        with pytest.raises(BootstrapApplicationError, match="FACTORY_REQUIRED"):
            BootstrapApplication(profile, (), _token=object())
        bootstrap.close()
        with pytest.raises(BootstrapApplicationError, match="NOT_FACTORY_ISSUED"):
            require_issued_bootstrap_application(bootstrap)
    finally:
        bootstrap.close()
        lease.close()
    assert not any((profile / name).exists() for name in CORE_FILES)


def test_partial_core_profile_fails_closed_without_modification(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application

    profile = tmp_path / "profile"
    profile.mkdir()
    (profile / "paper.sqlite3").write_bytes(b"partial")
    before = {path.name: path.read_bytes() for path in profile.iterdir()}
    lease = ProfileLease.acquire(profile)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            create_bootstrap_application(profile, lease)
        assert failure.value.code == "PAPER_BOOTSTRAP_PARTIAL_CORE_STATE"
        assert (profile / "paper.sqlite3").read_bytes() == before["paper.sqlite3"]
        assert not any((profile / name).exists() for name in CORE_FILES if name != "paper.sqlite3")
        lease.assert_owner()
    finally:
        lease.close()


def test_bootstrap_rejects_complete_unconfigured_core_without_opening_it(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application

    profile = tmp_path / "profile"
    profile.mkdir()
    for name in CORE_FILES[1:]:
        (profile / name).write_bytes(("sentinel:" + name).encode())
    before = {name: (profile / name).read_bytes() for name in CORE_FILES[1:]}
    lease = ProfileLease.acquire(profile)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            create_bootstrap_application(profile, lease)
        assert failure.value.code == "PAPER_BOOTSTRAP_CORE_STATE_REQUIRES_CONFIGURED_FACTORY"
        assert {name: (profile / name).read_bytes() for name in CORE_FILES[1:]} == before
        assert not (profile / CORE_FILES[0]).exists()
    finally:
        lease.close()


def test_bootstrap_http_exposes_status_and_rejects_control_without_writes(tmp_path):
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        with urlopen(backend.url + "api/workbench", timeout=3) as response:
            state = json.load(response)
        assert state["application"]["status"] == "NOT_READY"
        with urlopen(backend.url + "workbench.js", timeout=3) as response:
            token = json.loads(
                re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1]
            )
        request = Request(
            backend.url + "api/workbench/pause",
            data=b"{}",
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as failure:
            urlopen(request, timeout=3)
        assert failure.value.code == 422
    finally:
        backend.close()
        bootstrap.close()
        lease.close()
    assert not any((profile / name).exists() for name in CORE_FILES)


def test_initial_minute_setup_uses_only_local_account_scoped_source_readiness(tmp_path, monkeypatch):
    from types import MappingProxyType

    from aq_next.data import paper_market_data as market, paper_phase_evidence as phase
    from aq_next.desktop import start_backend
    from aq_next.paper_account_config import FILE_NAME
    from aq_next.paper_runtime_resources import WindowsNtpClock
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))

    def state():
        with urlopen(backend.url + "api/workbench", timeout=5) as response:
            return json.load(response)

    def forbid_clock(*_args, **_kwargs):
        pytest.fail("first-setup status must not sample a clock")

    monkeypatch.setattr(WindowsNtpClock, "__init__", forbid_clock)
    real_catalog = phase._AUDITED_PHASE_SOURCE_FACTORY_CATALOG
    try:
        assert "minute_setup" not in state()["account_configuration"]
        initialized = bootstrap.initialize_account(
            command_key="minute-first-setup", initial_cash="100000.00",
        )
        assert initialized["status"] == "INITIALIZED"
        initial = state()
        account_id = initial["account_setup"]["account"]["account_id"]
        assert initial["account_configuration"]["status"] == "UNCONFIGURED"
        assert initial["account_configuration"]["minute_setup"] == {
            "account_id": account_id, "selectable": False, "runtime_admitted": False,
            "reason_code": "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY", "scope": None,
        }

        minute_ids = ("controlled.minute.contract",)
        minute_catalog = MappingProxyType({object: ("controlled.minute", minute_ids[0])})
        monkeypatch.setattr(market._MINUTE_SOURCE_OWNER_STATE, "registry", minute_catalog)
        monkeypatch.setattr(market, "_REGISTERED_PARTIAL_SOURCE_PROVIDERS", minute_catalog)
        assert state()["account_configuration"]["minute_setup"]["reason_code"] == "PHASE_PROVIDER_NOT_READY"

        local_facts = {}
        monkeypatch.setattr(phase, "_isolated_setup_facts", local_facts, raising=False)
        exec(
            "def _isolated_setup_rights(**request):\n"
            "    return request == _isolated_setup_facts\n",
            phase.__dict__,
        )
        try:
            registration_options = {
                "provider_id": "controlled.phase",
                "provider_contract_id": "controlled.phase.contract",
                "contract_identity_sha256": "a" * 64,
                "exchanges": ("SSE", "SZSE"),
                "phase_ids": tuple(sorted(phase._PHASE_SPEC)),
                "factory_version": "controlled-setup@1",
                # This function would fail if called as a runtime factory.
                "factory": phase._phase_provider_contract_identity_digest,
                "_token": phase._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
            }

            def install(**options):
                registration = phase._AuditedPhaseSourceFactoryRegistration(
                    **{**registration_options, **options},
                )
                with phase._phase_source_catalog_mutation():
                    phase._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = MappingProxyType({
                        registration.provider_contract_id: registration,
                    })

            with pytest.raises(phase.PhaseEvidenceError) as external:
                install(read_setup_rights=lambda **_request: True)
            assert external.value.code == "PHASE_SOURCE_FACTORY_NOT_MODULE_OWNED"
            install(exchanges=("SSE",), read_setup_rights=phase._isolated_setup_rights)
            assert state()["account_configuration"]["minute_setup"]["reason_code"] == "PHASE_PROVIDER_NOT_READY"
            install()
            assert state()["account_configuration"]["minute_setup"]["reason_code"] == "ACCOUNT_CONFIG_MINUTE_SOURCE_RIGHTS_NOT_READY"
            install(read_setup_rights=phase._isolated_setup_rights)

            local_facts.update(
                profile_lease=lease, account_id="other-paper-account",
                universe_mode="ALL_MARKET", minute_contract_ids=minute_ids,
                phase_contract_id=registration_options["provider_contract_id"],
                exchanges=registration_options["exchanges"], phase_ids=registration_options["phase_ids"],
            )
            assert state()["account_configuration"]["minute_setup"]["selectable"] is False
            local_facts.update(account_id=account_id, universe_mode="SELECTED_SYMBOLS")
            assert state()["account_configuration"]["minute_setup"]["selectable"] is False
            local_facts.update(universe_mode="ALL_MARKET")
            assert state()["account_configuration"]["minute_setup"] == {
                "account_id": account_id, "selectable": True, "runtime_admitted": False,
                "reason_code": None,
                "scope": {"universe_mode": "ALL_MARKET", "exchanges": ["SSE", "SZSE"],
                          "symbol_selection": "SERVER_DERIVED"},
            }
            assert not (profile / FILE_NAME).exists()
            assert not (profile / "model-budget.sqlite3").exists()
            assert bootstrap.paper_application is None
        finally:
            del phase._isolated_setup_rights
    finally:
        with phase._phase_source_catalog_mutation():
            phase._AUDITED_PHASE_SOURCE_FACTORY_CATALOG = real_catalog
        backend.close()
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("active_only", [1, "true", None])
def test_bootstrap_http_rejects_non_boolean_active_only(tmp_path, active_only):
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        with urlopen(backend.url + "workbench.js", timeout=3) as response:
            token = json.loads(
                re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1]
            )
        request = Request(
            backend.url + "api/workbench/start_paper_application",
            data=json.dumps({
                "command_key": "strict-active-only",
                "active_only": active_only,
            }).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as failure:
            urlopen(request, timeout=3)
        assert failure.value.code == 422
        assert json.load(failure.value)["error"] == "PAPER_APPLICATION_REQUEST_INVALID"
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


# --------------------------------------------------------------------------
# The Paper execution client is built from ``quick_model`` only
# (``providers/budgeted.py``), so an account whose ``model_name`` names the
# deep model passes every field check and still fails much later, at host open,
# with PAPER_APPLICATION_MODEL_BINDING_MISMATCH.  Derivation must refuse it up
# front and say why, while still allowing the quick model through.
# --------------------------------------------------------------------------


def _configure_models(
    profile: Path, *, profile_lease: ProfileLease, quick: str, deep: str,
    with_key: bool = True,
) -> None:
    from aq_next.providers.settings import LLMSettingsStore

    payload = {
        "provider_type": "openai-compatible",
        "base_url": "https://api.example.invalid/v1",
        "quick_model": quick,
        "deep_model": deep,
        "deployment": "USER_CONFIGURED_REMOTE",
        "enabled": True,
        "display_name": "Test Remote",
    }
    if with_key:
        payload["api_key"] = "sk-test-not-a-real-credential"
    LLMSettingsStore(profile, profile_lease=profile_lease).save(payload)


def _derive_minimal(name: str) -> dict:
    return {
        "symbols": ["600519.SH"],
        "strategy_version": "paper-default@1",
        "model_name": name,
        "model_provider_id": "openai-compatible",
        # These guard tests exercise model bindability only.  Pin a clearly
        # user-declared controlled window so they do not make a live calendar
        # request or imply that calendar sourcing was tested here.
        "trading_days": ["2026-09-28", "2026-09-29"],
    }


def test_quick_model_is_accepted_by_derivation(tmp_path):
    """The bindable model must keep working -- the guard must not over-reject."""
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        workbench = _workbench(bootstrap)
        workbench.execute("initialize_account", {"command_key": "k1", "initial_cash": "100000.00"})
        _configure_models(
            profile, profile_lease=lease, quick="quick-model", deep="deep-model",
        )
        result = workbench.execute(
            "derive_account_configuration", {"minimal": _derive_minimal("quick-model")}
        )
        assert result["status"] == "DERIVED"
        assert result["configuration"]["model_name"] == "quick-model"
    finally:
        bootstrap.close()
        lease.close()


def test_deep_model_is_refused_by_derivation_with_a_named_reason(tmp_path):
    """Choosing the deep model must fail fast, naming the cause and the fix."""
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        workbench = _workbench(bootstrap)
        workbench.execute("initialize_account", {"command_key": "k1", "initial_cash": "100000.00"})
        _configure_models(
            profile, profile_lease=lease, quick="quick-model", deep="deep-model",
        )
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_account_configuration", {"minimal": _derive_minimal("deep-model")}
            )
        assert failure.value.code == "ACCOUNT_CONFIG_MODEL_NOT_EXECUTABLE"
        message = str(failure.value)
        # The message must name both models so the operator can act on it
        # without reading the source.
        assert "quick-model" in message
        assert "deep-model" in message
    finally:
        bootstrap.close()
        lease.close()


def test_unknown_model_is_refused_as_not_configured(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        workbench = _workbench(bootstrap)
        workbench.execute("initialize_account", {"command_key": "k1", "initial_cash": "100000.00"})
        _configure_models(
            profile, profile_lease=lease, quick="quick-model", deep="deep-model",
        )
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_account_configuration", {"minimal": _derive_minimal("never-configured")}
            )
        assert failure.value.code == "ACCOUNT_CONFIG_MODEL_NOT_CONFIGURED"
    finally:
        bootstrap.close()
        lease.close()


def test_guard_is_inert_on_an_unconfigured_profile(tmp_path):
    """An offline-demo placeholder must not be mistaken for a real model list.

    ``connection_settings()`` invents default model names when nothing is
    saved, so validating against them would refuse a legitimate derivation on
    a profile that simply has not configured a provider yet.
    """
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        workbench = _workbench(bootstrap)
        workbench.execute("initialize_account", {"command_key": "k1", "initial_cash": "100000.00"})
        # No model settings written at all.
        result = workbench.execute(
            "derive_account_configuration", {"minimal": _derive_minimal("anything-at-all")}
        )
        assert result["status"] == "DERIVED"
    finally:
        bootstrap.close()
        lease.close()


# --------------------------------------------------------------------------
# The trading-session envelope.
#
# ``PaperCoordinator._manual_plan`` refuses a manual order with
# ``INTRADAY_SESSION_CLOSED`` unless the trusted clock reading falls inside
# exactly one of the policy's sessions.  The UI cannot reproduce that rule
# without duplicating the session list, so the workbench publishes the window
# and the ticket states it before the operator submits.
#
# The envelope is decoration over a working order path, so the failure that
# matters most here is not "missing" but "wrong": a window the ledger does not
# honour would be worse than no window at all.  These tests pin the boundary
# semantics and the unknown-is-not-closed contract.
# --------------------------------------------------------------------------


def _paper_policy():
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config

    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-15T00:00:00+08:00",
        instruments=("600000.SH",),
    )


def test_execution_timing_envelope_reads_the_bound_policy():
    from aq_next.paper_bootstrap import execution_timing_envelope

    envelope = execution_timing_envelope(_paper_policy())
    assert envelope["policy_id"] == "INTRADAY_QUALIFIED_MARKET_EVENT@1"
    assert envelope["timezone"] == "Asia/Shanghai"
    assert envelope["sessions"] == [
        {"start": "09:30:00", "end": "11:30:00"},
        {"start": "13:00:00", "end": "15:00:00"},
    ]
    # The window comes from the policy manifest, not from a constant copied
    # into this module.  If the policy ever moves its sessions, this follows.
    assert envelope["source"] == "BOUND_POLICY_MANIFEST"


def test_execution_timing_envelope_publishes_no_clock_reading():
    """Open/closed is the ledger's answer, not this endpoint's.

    A cached reading here would go stale between polls and would be judged by a
    different clock than the one the ledger refuses against, so the envelope
    deliberately carries only the policy's session times.
    """
    from aq_next.paper_bootstrap import execution_timing_envelope

    envelope = execution_timing_envelope(_paper_policy())
    assert "open" not in envelope
    assert "now" not in envelope
    assert "reading" not in envelope
    # The boundary is *named* rather than implied: the ledger requires
    # ``upper < end``, so the last acceptable instant is the end minus the
    # reading width -- not the end itself.
    assert envelope["last_acceptable_instant"] == "exclusive_session_end"


def test_execution_timing_envelope_is_absent_without_a_policy():
    """Absence must be ``None``, so the UI can say "unknown".

    Reporting a default window for an account that has none would be inventing
    a fact about when its orders are accepted.
    """
    from aq_next.paper_bootstrap import execution_timing_envelope

    assert execution_timing_envelope(None) is None
    assert execution_timing_envelope(object()) is None
    assert execution_timing_envelope("PAPER_DEFAULT_POLICY") is None


def test_execution_timing_envelope_is_absent_for_a_policy_without_sessions():
    """A synthetic policy has no sessions; that is not an error.

    ``SyntheticIntradayPolicy`` has an intraday *shape* but declares no
    ``execution_timing`` manifest block, so it must report "unknown" rather
    than being mistaken for the Paper default's market sessions.
    """
    from aq_next.execution.intraday_policy import SyntheticIntradayPolicy
    from aq_next.paper_bootstrap import execution_timing_envelope

    assert execution_timing_envelope(SyntheticIntradayPolicy) is None


def test_configured_policy_answers_before_the_host_is_open():
    """During setup there is no bound spec, but the window is already known.

    The configuration records which policy the account will trade under, so an
    operator can see the sessions while they are still filling in the form.
    """
    from aq_next.paper_bootstrap import _configured_policy, execution_timing_envelope

    envelope = execution_timing_envelope(
        _configured_policy(
            {"status": "CONFIGURED", "configuration": {"policy_id": "PAPER_DEFAULT_POLICY"}}
        )
    )
    assert envelope["sessions"] == [
        {"start": "09:30:00", "end": "11:30:00"},
        {"start": "13:00:00", "end": "15:00:00"},
    ]


def test_configured_policy_declines_anything_it_does_not_recognise():
    from aq_next.paper_bootstrap import _configured_policy, execution_timing_envelope

    for absent in (
        None,
        "not-a-mapping",
        {},
        {"configuration": None},
        {"configuration": "not-a-mapping"},
        {"configuration": {"policy_id": "SOME_FUTURE_POLICY"}},
    ):
        assert execution_timing_envelope(_configured_policy(absent)) is None, absent


def test_status_publishes_the_envelope_on_both_of_its_branches():
    """The window must be published before *and* after the host opens.

    ``BootstrapWorkbench.status()`` sources it two different ways -- from the
    stored configuration while the host is shut, and from the bound
    ``spec.policy`` once it is open.  Attaching the field on only one branch
    would blank the ticket at exactly the moment trading becomes possible.

    The pre-open branch is exercised end to end in
    ``test_configured_policy_answers_before_the_host_is_open`` and by the HTTP
    probe (``.workbuddy-ai/audit/probe_session_envelope_http.py``).  The
    open branch cannot be reached from a test without either a live upstream
    market-data probe or a faked ``real_data_ready`` flag, and faking readiness
    is the one thing this project does not accept as evidence.  So the open
    branch is asserted *structurally* here, and that limitation is stated
    rather than hidden behind a skip.
    """
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "src/aq_next/paper_bootstrap.py").read_text(
        encoding="utf-8"
    )
    # Two attachments, one per branch.
    assert source.count('state["execution_timing"] = execution_timing_envelope(') == 1, (
        "the open branch must attach the envelope to the delegated status"
    )
    assert source.count(
        '"execution_timing": execution_timing_envelope(_configured_policy(account_configuration))'
    ) == 1, "the pre-open branch must attach the envelope to the static status"

    # And each attachment must read the object that branch actually has: the
    # bound spec when open, the stored configuration when shut.
    assert "self.application.paper_application.spec.policy" in source
    assert "_configured_policy(account_configuration)" in source
def test_pending_restore_allows_only_read_only_attempt_history_page(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from aq_next.desktop import start_backend
    import aq_next.paper_profile as paper_profile
    import aq_next.persistence.profile_restore_attempt_history as history_owner
    from aq_next.paper_bootstrap import BootstrapWorkbench
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    page = {
        "schema_id": "AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1",
        "profile_id": "leased-profile",
        "through_seq": 0,
        "through_digest": None,
        "events": [],
        "next_cursor": None,
    }
    calls = []
    monkeypatch.setattr(
        paper_profile, "load_paper_profile",
        lambda exact_lease: SimpleNamespace(profile_id="leased-profile")
        if exact_lease is lease else pytest.fail("wrong profile lease"),
    )
    monkeypatch.setattr(history_owner, "query_attempts", lambda **kwargs: calls.append(kwargs) or dict(page))
    handler = handler_for_bootstrap(bootstrap)
    handler._restore_marker_status = lambda _self: "PENDING"
    backend = start_backend(handler=handler)
    try:
        with urlopen(backend.url + "workbench.js", timeout=3) as response:
            token = json.loads(re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1])
        request = Request(
            backend.url + "api/workbench/restore_attempt_history_page",
            data=json.dumps({"limit": 5}).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with urlopen(request, timeout=3) as response:
            result = json.load(response)
        assert result == {**page, "execution_authority": False}
        assert calls == [{"target_profile_id": "leased-profile", "cursor": None, "limit": 5}]
        assert bootstrap.paper_application is None

        bad_identity = Request(
            backend.url + "api/workbench/restore_attempt_history_page",
            data=json.dumps({"profile_id": "caller-choice"}).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as invalid:
            urlopen(bad_identity, timeout=3)
        assert invalid.value.code == 400
        assert json.load(invalid.value)["code"] == "PROFILE_RESTORE_ATTEMPT_REQUEST_INVALID"

        blocked = Request(
            backend.url + "api/workbench/initialize_account",
            data=b"{}",
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as rejected:
            urlopen(blocked, timeout=3)
        assert rejected.value.code == 409
        assert json.load(rejected.value)["code"] == "PROFILE_RESTORE_PENDING"
        assert bootstrap.paper_application is None
    finally:
        backend.close()
        bootstrap.close()
        lease.close()
