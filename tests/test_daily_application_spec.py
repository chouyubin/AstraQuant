"""CONTROLLED frozen daily configuration projection, not runtime readiness."""
from dataclasses import replace
import json

import pytest

from aq_next.paper_application import (
    PaperApplicationError, _validate_spec, spec_from_account_configuration,
)
from aq_next.paper_account_config import _canonical
from test_daily_account_config import body


def spec(**readiness):
    candidate = body()
    return spec_from_account_configuration(
        candidate,
        **{name: candidate[name] for name in (
            "model_grant_id", "model_grant_version", "model_account_id", "model_name", "model_provider_id",
        )},
        **readiness,
    )


def test_daily_spec_preserves_frozen_policy_and_requires_original_assembled_entry():
    value = spec()
    assert value.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert value.policy.manifest()["implementation"] == "paper-default-policy/10"
    assert json.loads(value.execution_bundle_json)["risk_window_clock"] == "TARGET_DAY_OPEN"
    assert value.phase_execution_binding_json is None
    assert value.model_ready is False and value.paper_fill_ready is False
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CONFIG7_ASSEMBLED_OPEN_REQUIRED"):
        _validate_spec(value)
    _validate_spec(value, allow_config7_policy=True)


@pytest.mark.parametrize("change", ["phase", "contract", "identity"])
def test_daily_spec_cannot_mix_phase_or_drop_its_frozen_config_identity(change):
    value = spec()
    if change == "phase":
        value = replace(value, phase_execution_binding_json="{}")
    elif change == "contract":
        bundle = json.loads(value.execution_bundle_json)
        bundle["risk_window_clock"] = "BROWSER_NOW"
        value = replace(value, execution_bundle_json=_canonical(bundle))
    else:
        value = replace(value, account_configuration_schema=None, account_configuration_digest=None, execution_bundle_json=None)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CONFIG7_SPEC_INVALID"):
        _validate_spec(value, allow_config7_policy=True)


@pytest.mark.parametrize("field", ["model_ready", "paper_fill_ready"])
def test_configuration_projection_cannot_self_issue_runtime_readiness(field):
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CONFIG7_CAPABILITY_NOT_READY"):
        spec(**{field: True})
