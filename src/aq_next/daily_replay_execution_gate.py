"""Fail-closed entry for daily replay admission.

This gate may bind D-034 market time for a local qualification inspection,
but it never reads historical snapshots or starts replay execution.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from aq_next.data import paper_market_data


_SOURCE_NOT_QUALIFIED = "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
_EXECUTION_NOT_AUTHORIZED = "PAPER_REPLAY_EXECUTION_NOT_AUTHORIZED"


def _error_code(error: Exception, fallback: str) -> str:
    code = getattr(error, "code", None)
    return code if type(code) is str and code else fallback


def _qualification_code(report: object) -> str | None:
    if isinstance(report, Mapping):
        codes = report.get("reason_codes")
    else:
        codes = getattr(report, "reason_codes", None)
    if type(codes) not in (tuple, list):
        return None
    for code in codes:
        if type(code) is str and code:
            return code
    return None


def _refusal(code: str) -> dict[str, Any]:
    return {
        "execution_status": "NOT_EXECUTED",
        "code": code,
        "source_qualified": False,
        "model_called": False,
        "orders_submitted": False,
        "final_acceptance": False,
    }


def refuse_unqualified_daily_replay(
    *, runtime, qualification, resources, application, profile_lease,
    execution_policy, knowledge_cutoff, decision_at, wall_valid_until,
    historical_reader=None, execute=None,
) -> dict:
    """Bind dual time, inspect local qualification, and always refuse execution."""
    del historical_reader, execute
    code = _SOURCE_NOT_QUALIFIED
    bound = False
    try:
        runtime.bind_daily_replay_market_time(
            knowledge_cutoff=knowledge_cutoff,
            decision_at=decision_at,
            wall_valid_until=wall_valid_until,
        )
        bound = True
    except Exception as error:
        code = _error_code(error, "PAPER_REPLAY_MARKET_TIME_BIND_FAILED")
    else:
        try:
            if paper_market_data._AUDITED_PIT_SOURCE_RIGHTS_CATALOG:
                code = _EXECUTION_NOT_AUTHORIZED
            else:
                report = qualification.inspect(
                    resources=resources,
                    application=application,
                    profile_lease=profile_lease,
                    execution_policy=execution_policy,
                )
                code = _qualification_code(report) or _SOURCE_NOT_QUALIFIED
        except Exception as error:
            code = _error_code(error, "PAPER_REPLAY_QUALIFICATION_INSPECTION_FAILED")
    finally:
        try:
            runtime.clear_daily_replay_market_time()
            bound = False
        except Exception as error:
            if bound:
                code = _error_code(error, "PAPER_REPLAY_MARKET_TIME_CLEAR_FAILED")

    return _refusal(code)
