"""Bound daily UI contract only; no assertion that a runtime is ready."""
from copy import deepcopy

from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_bootstrap import execution_timing_envelope
from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING


def _policy():
    return paper_default_daily_policy_from_config(
        policy_id="controlled-daily", known_at="2026-11-03T15:05:00+08:00",
        instruments=("600000.SH",), max_order_quantity=100,
        participation_rate="0.10", daily_bar_source_provider_contract_ids=("controlled/1",),
    )


def test_daily_timing_explains_bound_mode_without_inventing_current_open_state():
    envelope = execution_timing_envelope(_policy())
    assert envelope["policy_id"] == DAILY_NEXT_OPEN_TIMING
    assert envelope["source"] == "BOUND_POLICY_MANIFEST"
    assert envelope["bar_interval"] == "1d"
    assert envelope["price_time"] == "09:30:00"
    assert envelope["missing_bar_behavior"] == "AWAIT_EVIDENCE_KEEP_RESERVATIONS_NOTIFY"
    assert envelope["remaining_behavior"] == "END_AFTER_FIRST_COMPLETE_BAR_RELEASE_RESERVATIONS"
    assert envelope["cancellation_rule"] == "BEFORE_TARGET_DAY_OPEN_ONLY"
    assert not {"sessions", "open", "ready", "execution_authority"} & envelope.keys()


def test_invalid_daily_timing_keeps_ui_unknown():
    body = deepcopy(_policy().manifest())
    body["daily_open_simulation"]["price_rule"] = "HIGH_LOW_TOUCH"
    class InvalidPolicy:
        policy_id = "controlled-daily"
        def manifest(self):
            return body
    assert execution_timing_envelope(InvalidPolicy()) is None
    assert execution_timing_envelope(None) is None
