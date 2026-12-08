"""A NOT_READY CONFIG/7 account may open the advisory-only research lane.

The product splits two gates: "may this account research at all" and "may it
place orders".  A fresh CONFIG/7 account is refused at `start_paper_application`
by the readiness projection long before the advisory lane is considered, so the
paper worker never starts and the trusted-clock sample ages out.  These tests
pin the narrower admission: research-shaped reasons only, never an execution
grant, never an order.
"""
from __future__ import annotations

from copy import deepcopy
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_application import PaperApplication, PaperApplicationError
from aq_next.paper_bootstrap import (
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_runtime_resources import build_product_runtime_resources
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore
from test_daily_bootstrap_derivation import _human
from test_limited_research_now import manual as controlled_runtime
from test_paper_source_refresh_worker import bounded, source_app  # noqa: F401

BLOCKING = ("PAPER_EMERGENCY_STOP_ACTIVE", "PAPER_LEDGER_NOT_READY")
TRADING_DAYS = ["2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02",
                "2026-12-03", "2026-12-04", "2026-12-07"]


def _deferred_model_factory(profile_dir, configuration, *, profile_lease, **options):
    """Real product resources with only the local model verdict still deferred.

    A local llama-server that has not answered yet is the product's own
    "not ready" shape -- the research lane must open, the trade lane must not.
    """
    resources = build_product_runtime_resources(
        profile_dir, configuration, profile_lease=profile_lease, **options,
    )
    capability = resources.readiness_capability
    if capability is not None:
        resources.readiness_capability = replace(
            capability,
            model_ready=False,
            model_evidence="DEFERRED_LOCAL_PROCESS",
        )
    resources.model_ready = False
    return resources


@pytest.fixture
def config7(tmp_path):
    """A real derived CONFIG/7 account, opened but NOT_READY."""
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_deferred_model_factory,
    )
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        workbench.execute(
            "initialize_account",
            {"command_key": "advisory-init", "initial_cash": "100000.00"},
        )
        LLMSettingsStore(profile, profile_lease=lease).save({
            "provider_type": "openai-compatible",
            "base_url": "http://127.0.0.1:18998/v1",
            "quick_model": "qwen3-4b-local",
            "deep_model": "qwen3-4b-local",
            "deployment": "USER_CONFIGURED_LOCAL",
            "enabled": True,
            "display_name": "advisory lane fixture",
            "api_key": "sk-local-not-a-credential",
        })
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "AKSHARE", "timeout": 20},
        )
        derived = workbench.execute(
            "derive_daily_account_configuration",
            {"minimal": _human(
                model_name="qwen3-4b-local", data_binding_id="AKSHARE",
                trading_days=list(TRADING_DAYS),
            )},
        )
        workbench.execute("configure_account", {
            "command_key": "advisory-save",
            "configuration": derived["configuration"],
        })
        workbench.execute("assemble_account", {"command_key": "advisory-assemble"})
        bootstrap.read_current_account_identity()
        bootstrap.open_paper_application(command_key="advisory-open")
        yield bootstrap
    finally:
        try:
            bootstrap.close()
        finally:
            lease.close()


def _pin_reasons(monkeypatch, application, extra):
    """Replace only the readiness projection, keeping every other field real."""
    real = application.status()

    def status():
        state = deepcopy(real)
        state["status"] = "NOT_READY"
        state["reasons"] = [*real["reasons"], extra]
        return state

    monkeypatch.setattr(application, "status", status)


@pytest.mark.parametrize("extra", BLOCKING)
def test_blocking_reason_keeps_the_original_refusal(config7, monkeypatch, extra):
    application = config7.paper_application
    _pin_reasons(monkeypatch, application, extra)
    calls = []

    def refuse(**kwargs):
        calls.append(kwargs)
        raise AssertionError("control must not run for a blocking readiness code")

    monkeypatch.setattr(config7, "control_paper_application", refuse)
    result = config7.start_paper_application(command_key="advisory-blocked")
    assert result["status"] == "NOT_READY"
    assert "resume" not in result["steps"]
    assert "advisory_lane" not in result["steps"]
    assert extra in result["reasons"] and calls == []
    assert application._auto_tick is False
    assert application._runtime._ledger.snapshot()["new_enabled"] is False


def test_unknown_code_is_not_advisory_shaped(config7, monkeypatch):
    application = config7.paper_application
    _pin_reasons(monkeypatch, application, "SOMETHING_WEIRD")
    calls = []
    monkeypatch.setattr(
        config7, "control_paper_application",
        lambda **kwargs: calls.append(kwargs),
    )
    result = config7.start_paper_application(command_key="advisory-unknown")
    assert result["status"] == "NOT_READY"
    assert "resume" not in result["steps"]
    assert "SOMETHING_WEIRD" in result["reasons"] and calls == []
    assert application._auto_tick is False


def test_config7_not_ready_admits_only_the_advisory_lane(config7):
    application = config7.paper_application
    assert application._spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert application._uses_personal_research_tasks() is False
    reasons = application.status()["reasons"]
    assert reasons
    assert application._advisory_research_only_reasons(application.status()) == reasons

    result = config7.start_paper_application(command_key="advisory-start")
    assert result["status"] == "STARTED"
    steps = result["steps"]
    assert steps["advisory_lane"]["status"] == "ADMITTED"
    admitted = steps["advisory_lane"]["reasons"]
    assert admitted and all(application._advisory_reason_allowed(code) for code in admitted)
    # Binding the policy inside the start path clears the two policy reasons;
    # nothing else may appear that the pre-start projection did not have.
    assert set(admitted) <= set(reasons)
    assert "resume" in steps
    assert result["broker_capability"] is False and result["live_capability"] is False

    state = application.status()
    assert state["scheduler_worker"]["enabled"] is True
    assert state["scheduler_worker"]["running"] is True
    assert application._auto_tick is True
    # Advisory admission is not an execution grant: the order lane stays closed.
    assert state["status"] == "NOT_READY"
    ledger = application._runtime._ledger.snapshot()
    assert ledger["orders"] == {}
    assert ledger["cash"] == ledger["initial_cash"] == "100000.00"


def test_admitted_lane_runs_order_free_analysis(controlled_runtime):
    """The runtime half of the split: the pump drives advisory work, never orders."""
    app = controlled_runtime.app
    app._spec = replace(
        app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
    )
    app._assert_advisory_lane_owner()
    calls = []

    @contextmanager
    def dispatcher(**request):
        calls.append(request)
        raise PaperApplicationError("DAILY_OBSERVATION_VERIFIED_LOCAL_MODEL_REQUIRED")
        yield  # pragma: no cover

    controlled_runtime.resources.analysis_only_dispatcher = dispatcher
    before = deepcopy(app._runtime._ledger.snapshot())
    with pytest.raises(
        PaperApplicationError, match="DAILY_OBSERVATION_VERIFIED_LOCAL_MODEL_REQUIRED",
    ):
        app.tick(bounded())
    assert calls and calls[0]["application"] is app
    recorded = app._limited_analysis_status
    assert recorded["status"] == "NOT_READY"
    assert recorded["reason_code"] == "DAILY_OBSERVATION_VERIFIED_LOCAL_MODEL_REQUIRED"
    assert recorded["trade_eligible"] is False and recorded["hold_eligible"] is False
    assert recorded["orders_created"] == 0
    after = app._runtime._ledger.snapshot()
    assert after["orders"] == before["orders"] == {}
    # Cash is whatever this fixture's account opened with; the point is that the
    # advisory round cannot move it.
    assert after["cash"] == before["cash"]
    assert after["new_enabled"] is False
