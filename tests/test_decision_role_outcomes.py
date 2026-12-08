"""A role that ran and failed must not be reported as "never executed".

The decision record's ``roles[]`` used to collapse every non-timeout error into
``SKIPPED``, so a role that really executed and returned an invalid payload read
as "this run stopped before this role" — to the UI, to the logs and to anyone
reading the record.  These tests pin the four honest outcomes.
"""

from __future__ import annotations

import pytest

from aq_next.research.limited_analysis import (
    DECISION_ROLE_STATUSES,
    MODEL_ROLE_IDS,
    _ROLE_OUTCOME_PREFIX,
    _decision_roles,
    _role_status,
)


def test_a_failed_role_is_reported_as_failed() -> None:
    assert _role_status("LIMITED_ANALYSIS_OUTPUT_INVALID") == "FAILED"


def test_a_timeout_is_reported_as_timeout() -> None:
    assert _role_status("LIMITED_ANALYSIS_ROLE_TIMEOUT") == "TIMEOUT"


@pytest.mark.parametrize("error", ["LIMITED_ANALYSIS_TIMEOUT", "ROLE_TIMEOUT_AFTER_DEADLINE"])
def test_any_timeout_shaped_code_is_a_timeout(error: str) -> None:
    assert _role_status(error) == "TIMEOUT"


def test_a_role_without_an_error_is_ok() -> None:
    assert _role_status(None) == "OK"


def test_failed_is_part_of_the_decision_vocabulary() -> None:
    assert "FAILED" in DECISION_ROLE_STATUSES
    assert set(_ROLE_OUTCOME_PREFIX) <= DECISION_ROLE_STATUSES


def _record(role_id: str, *, error: str | None, status: str = "LIMITED_ANALYSIS") -> dict:
    conclusion: dict = {"phase": "OUTPUT"}
    if error is None:
        conclusion["analysis"] = {"summary": "量价配合，短期偏强", "evidence_refs": ["saved-analysis:abc"]}
    return {"role_id": role_id, "error": error, "status": status, "conclusion": conclusion}


def test_a_role_that_ran_and_failed_says_failed_in_the_record() -> None:
    roles = (_record("market_analyst", error="LIMITED_ANALYSIS_OUTPUT_INVALID"),)
    rows = {row["role_id"]: row for row in _decision_roles({}, roles, visible=True)}
    market = rows["market_analyst"]
    assert market["status"] == "FAILED"
    assert market["conclusion"].startswith("failed: LIMITED_ANALYSIS_OUTPUT_INVALID")
    assert "not executed" not in market["conclusion"]


def test_a_role_that_never_ran_still_says_not_executed() -> None:
    rows = {row["role_id"]: row for row in _decision_roles({}, (), visible=True)}
    assert set(rows) == set(MODEL_ROLE_IDS)
    for row in rows.values():
        assert row["status"] == "SKIPPED"
        assert row["conclusion"].startswith("not executed")


def test_a_successful_role_keeps_its_evidence() -> None:
    roles = (_record("market_analyst", error=None),)
    rows = {row["role_id"]: row for row in _decision_roles({}, roles, visible=True)}
    market = rows["market_analyst"]
    assert market["status"] == "OK"
    assert market["evidence_refs"] == ["saved-analysis:abc"]
