"""Saving a model connection must say whether it can still drive the account.

The Paper account configuration records the model id and endpoint it was
assembled with, and ``start`` refuses the pair when the saved connection
disagrees (``PAPER_MODEL_ROUTE_NOT_READY``).  The settings surface used to
report a plain ``SAVED``, so a user could store a connection -- including a
cloud endpoint that can never auto-run under the personal research policy --
and only discover the mismatch at the next start.  The verdict below is what
that surface now reports.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench, model_account_binding_verdict


@pytest.fixture
def profile_lease(tmp_path: Path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    try:
        yield lease
    finally:
        lease.close()


def _connection(**overrides) -> dict:
    config = {
        "quick_model": "qwen3-4b-local",
        "deep_model": "qwen3-4b-local",
        "base_url": "http://127.0.0.1:18998/v1",
        "deployment": "USER_CONFIGURED_LOCAL",
    }
    config.update(overrides)
    return {"config": config}


def _account(model: str = "qwen3-4b-local", endpoint: str = "http://127.0.0.1:18998/v1") -> dict:
    return {
        "model_name": model,
        "team_role_routes": [
            {"role": "market_analyst", "primary": {"requested_model_id": model,
                                                   "endpoint_identity": endpoint}},
        ],
    }


def test_matching_local_connection_is_auto_run_eligible():
    verdict = model_account_binding_verdict(_connection(), _account())

    assert verdict["schema"] == "AQN-MODEL-ACCOUNT-BINDING/1"
    assert verdict["status"] == "CONFIGURED"
    assert verdict["matches"] is True
    assert verdict["auto_run_eligible"] is True
    assert verdict["reason_codes"] == []
    assert verdict["execution_authority"] is False


def test_changed_model_id_is_reported_before_the_next_start():
    verdict = model_account_binding_verdict(
        _connection(quick_model="qwen3-4b-local", deep_model="qwen3-4b-local"),
        _account(model="qwen3.6-35b-a3b-local"),
    )

    assert verdict["matches"] is False
    assert verdict["model_matches"] is False
    assert verdict["account_model"] == "qwen3.6-35b-a3b-local"
    assert "PAPER_MODEL_ROUTE_NOT_READY" in verdict["reason_codes"]
    assert verdict["auto_run_eligible"] is False


def test_changed_endpoint_is_a_route_mismatch_even_for_the_same_model():
    verdict = model_account_binding_verdict(
        _connection(base_url="http://127.0.0.1:8080/v1"),
        _account(),
    )

    assert verdict["matches"] is False
    assert verdict["model_matches"] is True
    assert verdict["endpoint_matches"] is False
    assert "PAPER_MODEL_ROUTE_NOT_READY" in verdict["reason_codes"]


def test_a_cloud_connection_that_matches_the_account_may_auto_run():
    verdict = model_account_binding_verdict(
        _connection(quick_model="mimo-v2.6-flash", deep_model="mimo-v2.6-flash",
                    base_url="https://token-plan-cn.xiaomimimo.com/v1",
                    deployment="USER_CONFIGURED_REMOTE"),
        _account(model="mimo-v2.6-flash",
                 endpoint="https://token-plan-cn.xiaomimimo.com/v1"),
    )

    # A cloud destination is no longer a second-class route: the personal
    # research policy stopped demanding a loopback Qwen server, so an account
    # assembled against a cloud route can auto-run. ``local_deployment`` stays
    # false purely as a fact about the host.
    assert verdict["matches"] is True
    assert verdict["local_deployment"] is False
    assert verdict["auto_run_eligible"] is True
    assert verdict["reason_codes"] == []


def test_an_unsupported_deployment_label_blocks_auto_run():
    verdict = model_account_binding_verdict(
        _connection(quick_model="mimo-v2.6-flash", deep_model="mimo-v2.6-flash",
                    base_url="https://token-plan-cn.xiaomimimo.com/v1",
                    deployment="MANAGED_HOSTED"),
        _account(model="mimo-v2.6-flash",
                 endpoint="https://token-plan-cn.xiaomimimo.com/v1"),
    )

    assert verdict["matches"] is True
    assert verdict["auto_run_eligible"] is False
    assert verdict["reason_codes"] == ["PAPER_MODEL_DEPLOYMENT_UNSUPPORTED"]


def test_a_loopback_hostname_is_local_but_a_lookalike_is_not():
    local = model_account_binding_verdict(_connection(base_url="http://localhost:18998/v1"), _account())
    assert local["local_deployment"] is True

    lookalike = model_account_binding_verdict(
        _connection(base_url="http://127.0.0.1.evil.example/v1"), _account(),
    )
    assert lookalike["local_deployment"] is False


def test_without_a_configuration_the_connection_alone_is_reported():
    verdict = model_account_binding_verdict(_connection(), None)

    assert verdict["status"] == "UNCONFIGURED"
    assert verdict["matches"] is None
    assert verdict["auto_run_eligible"] is False
    assert verdict["execution_authority"] is False


def test_the_command_is_read_only_and_reports_unconfigured(tmp_path: Path, profile_lease: ProfileLease):
    profile = tmp_path / "profile"
    workbench = Workbench(profile, profile_lease=profile_lease)

    result = workbench.execute("model_account_binding", {})
    assert result["status"] in {"UNCONFIGURED", "UNVERIFIED"}
    assert result["matches"] is None
    assert result["execution_authority"] is False
    assert not (profile / "paper-account-config.json").exists()


def test_the_command_rejects_unknown_payload_keys(tmp_path: Path, profile_lease: ProfileLease):
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)

    with pytest.raises(ValueError, match="MODEL_ACCOUNT_BINDING_REQUEST_INVALID"):
        workbench.execute("model_account_binding", {"config": {"quick_model": "x"}})
