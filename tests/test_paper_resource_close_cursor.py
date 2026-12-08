from __future__ import annotations

import threading
import time
from uuid import uuid4

import pytest

from aq_next.paper_resource_close import (
    PaperCloseAdmission,
    PaperCloseError,
    ResourceCloseCursor,
)


def _bounded(closers, timeout=1.0):
    admission = PaperCloseAdmission()
    generation, deadline = admission.begin_generation(str(uuid4()), timeout)
    return admission, generation, deadline, ResourceCloseCursor(tuple(closers), admission=admission)


def test_compatibility_wrappers_and_bounded_cursor_share_success_prefix():
    calls = []
    cursor = ResourceCloseCursor((lambda: calls.append("first"), lambda: calls.append("second")))
    first, second = cursor.compatibility_closers

    assert first() is None
    assert cursor.status().next_action_index == 1
    assert cursor.close_all_compat().state == "COMPLETE"
    assert second() is None
    assert cursor.close_all_compat().next_action_index == 2
    assert calls == ["first", "second"]


def test_bounded_timeout_keeps_one_callback_worker_and_retry_observes_it():
    entered = threading.Event()
    release = threading.Event()
    calls = []

    def slow_close():
        calls.append("close")
        entered.set()
        assert release.wait(2.0)

    admission, generation, deadline, cursor = _bounded((slow_close,), timeout=0.12)
    first = cursor.advance_bounded(close_generation=generation, deadline=deadline)
    assert entered.is_set()
    assert first.state == "RUNNING"
    assert first.next_action_index == 0
    assert calls == ["close"]

    release.set()
    retry_deadline = admission.issue_retry_deadline(generation, 1.0)
    advanced = cursor.advance_bounded(close_generation=generation, deadline=retry_deadline)
    assert advanced.state == "COMPLETE"
    assert advanced.next_action_index == 1
    assert calls == ["close"]


def test_uncertain_callback_result_is_sticky_and_rejects_compatibility_replay():
    calls = []

    def result_claims_closed():
        calls.append("called")
        return {"closed": True}

    cursor = ResourceCloseCursor((result_claims_closed, lambda: calls.append("later")))
    with pytest.raises(PaperCloseError, match="PAPER_RESOURCE_CLOSE_OUTCOME_UNKNOWN"):
        cursor.close_all_compat()
    assert cursor.status().state == "OUTCOME_UNKNOWN"
    assert cursor.status().next_action_index == 0
    with pytest.raises(PaperCloseError, match="PAPER_RESOURCE_CLOSE_OUTCOME_UNKNOWN"):
        cursor.close_all_compat()
    assert calls == ["called"]


@pytest.mark.parametrize("timeout", [True, 0, -1, 60.01, float("inf"), float("nan")])
def test_generation_timeout_rejects_invalid_values_without_latching(timeout):
    admission = PaperCloseAdmission()
    with pytest.raises(PaperCloseError, match="PAPER_RESOURCE_CLOSE_TIMEOUT_INVALID"):
        admission.begin_generation(str(uuid4()), timeout)
    assert admission.snapshot()["generation"] is None


def test_cursor_rejects_foreign_generation_and_deadline_before_callback():
    calls = []
    admission, generation, deadline, cursor = _bounded((lambda: calls.append("called"),))
    foreign_gate = PaperCloseAdmission()
    foreign_generation, foreign_deadline = foreign_gate.begin_generation(str(uuid4()), 1.0)

    with pytest.raises(PaperCloseError, match="PAPER_CLOSE_CAPABILITY_INVALID"):
        cursor.advance_bounded(close_generation=foreign_generation, deadline=foreign_deadline)
    assert calls == []
    admission.validate_capabilities(generation, deadline)


def test_bounded_cursor_entrypoints_require_deadline_before_any_state_change():
    calls = []
    admission = PaperCloseAdmission()
    generation, _deadline = admission.begin_generation(str(uuid4()), 1.0)
    cursor = ResourceCloseCursor((lambda: calls.append("called"),), admission=admission)
    before = cursor.status(close_generation=generation)

    for operation in (cursor.advance_bounded, cursor.close_all_bounded):
        with pytest.raises(PaperCloseError, match="PAPER_CLOSE_CAPABILITY_INVALID"):
            operation(close_generation=generation, deadline=None)

    assert cursor.status(close_generation=generation) == before
    assert calls == []
    with pytest.raises(PaperCloseError, match="PAPER_CLOSE_CAPABILITY_INVALID"):
        admission.wait_for_quiescence(None, generation)
    with pytest.raises(PaperCloseError, match="PAPER_CLOSE_CAPABILITY_INVALID"):
        admission.wait_for_external_quiescence(None, generation)


def test_bounded_cursor_rejects_stale_or_constructed_deadline_before_callback():
    calls = []
    admission = PaperCloseAdmission()
    generation, stale_deadline = admission.begin_generation(str(uuid4()), 1.0)
    cursor = ResourceCloseCursor((lambda: calls.append("called"),), admission=admission)
    current_deadline = admission.issue_retry_deadline(generation, 1.0)
    before = cursor.status(close_generation=generation)

    for invalid in (stale_deadline, object()):
        with pytest.raises(PaperCloseError, match="PAPER_CLOSE_CAPABILITY_INVALID"):
            cursor.close_all_bounded(close_generation=generation, deadline=invalid)

    assert cursor.status(close_generation=generation) == before
    assert calls == []
    assert cursor.close_all_bounded(
        close_generation=generation, deadline=current_deadline
    ).state == "COMPLETE"
    assert calls == ["called"]


def test_bound_legacy_compatibility_close_cannot_bypass_a_generation():
    calls = []
    admission = PaperCloseAdmission()
    generation, deadline = admission.begin_generation(str(uuid4()), 1.0)
    cursor = ResourceCloseCursor((lambda: calls.append("closed"),), admission=admission)

    with pytest.raises(PaperCloseError, match="PAPER_CLOSE_ADMISSION_LATCHED"):
        cursor.close_all_compat()
    assert calls == []
    bounded = cursor.close_all_bounded(close_generation=generation, deadline=deadline)
    assert bounded.state == "COMPLETE"
    assert calls == ["closed"]
