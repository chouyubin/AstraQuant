"""CONFIG/7 accounts must be able to run the advisory five-role lane.

The lane admits no trade task, creates no order and reads no execution
readiness, so an account that is not yet fully qualified may still observe
research.  The gate is a deny-list, not an allow-list: only emergency stop, a
foreign lease and ledger/identity damage stop the lane.  Trade tasks keep their
full qualification requirements -- this file only covers the advisory lane.
"""
from dataclasses import replace

import pytest

from test_paper_source_refresh_worker import POINT, bounded, source_app  # noqa: F401


@pytest.fixture
def config7(source_app, monkeypatch):
    case = source_app
    app = case.app
    app._spec = replace(
        app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
    )
    case.resources.analysis_only_dispatcher = lambda **_: None
    case.reasons = [
        "PAPER_FILL_NOT_READY",
        "MODEL_CAPABILITY_NOT_READY",
        "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
        "PAPER_DAILY_LISTING_WAITING_OBSERVATION",
        "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY",
    ]
    monkeypatch.setattr(app, "status", lambda: {
        "status": "NOT_READY",
        "reasons": case.reasons,
        "runtime": {"ledger": app._runtime._ledger.snapshot()},
    })
    return case


def test_config7_unqualified_account_reaches_the_advisory_lane(config7):
    app = config7.app
    assert app._limited_analysis_request_allowed(app.status()) is True


def test_config7_advisory_lane_does_not_wait_for_the_inference_receipt(config7):
    # The receipt is produced by a completed multi-role inference; requiring it
    # before the run that produces it is circular. The run probes the model.
    app = config7.app
    config7.reasons.append("PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED")
    assert app._limited_analysis_request_allowed(app.status()) is True


def test_config7_advisory_lane_tolerates_codes_it_has_never_seen(config7):
    # A fresh account reported PAPER_TRUSTED_CLOCK_STALE,
    # PAPER_TEAM_CAPACITY_TIME_NOT_QUALIFIED and
    # PAPER_CONFIG6_VALUATION_LEDGER_OR_CLOCK_NOT_READY -- codes no allowlist had
    # enumerated, so every wake was refused for an invisible reason. A missing
    # input is the research answer, not a reason to refuse asking.
    app = config7.app
    config7.reasons.append("PAPER_CONFIG6_VALUATION_LEDGER_OR_CLOCK_NOT_READY")
    config7.reasons.append("PAPER_TRUSTED_CLOCK_STALE")
    config7.reasons.append("PAPER_TEAM_CAPACITY_TIME_NOT_QUALIFIED")
    assert app._limited_analysis_request_allowed(app.status()) is True


@pytest.mark.parametrize(
    "blocking",
    ["PAPER_EMERGENCY_STOP_ACTIVE", "PAPER_PROFILE_LEASE_LOST", "PAPER_LEDGER_NOT_READY"],
)
def test_config7_advisory_lane_stops_for_untrustworthy_state(config7, blocking):
    # These make the observation itself untrustworthy, so the lane must not run.
    app = config7.app
    config7.reasons.append(blocking)
    assert app._limited_analysis_request_allowed(app.status()) is False


def test_config7_ready_account_uses_the_qualified_path_not_the_advisory_one(config7):
    app = config7.app
    assert app._limited_analysis_request_allowed({"status": "READY", "reasons": []}) is False


def test_config7_advisory_lane_needs_a_dispatchable_resources_owner(config7):
    app = config7.app
    config7.resources.analysis_only_dispatcher = None
    assert app._limited_analysis_request_allowed(app.status()) is False
