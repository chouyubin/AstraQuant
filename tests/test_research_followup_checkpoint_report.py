"""Bounded follow-up receipt: primitive normalization and explicit truncation.

The scheduler persists the receipt as bounded JSON (depth, string length,
key shape, list width). These tests pin the product-side shape: whatever goes
into `_followup_checkpoint_report` is normalized onto that contract with a
visible marker, while the scheduler's own limits stay untouched.
"""
from types import MappingProxyType

import pytest

from aq_next.paper_application import (
    PaperApplication,
    _FOLLOWUP_RECEIPT_MAX_DEPTH,
    _FOLLOWUP_RECEIPT_MAX_LIST_ITEMS,
    _FOLLOWUP_RECEIPT_MAX_STRING,
)
from aq_next.paper_scheduler import (
    _MAX_FOLLOWUP_REPORT_BYTES,
    _MAX_OUTCOME_DEPTH,
    _MAX_OUTCOME_STRING,
    PaperScheduler,
    PaperSchedulerError,
    _bounded_outcome,
    _canonical,
)


ACCOUNT = "receipt-account"
CONFIG = "c" * 64
NEXT_RUN_AT = "2026-12-01T22:33:16+08:00"


def receipt(report):
    return PaperApplication._followup_checkpoint_report(report)


def followup_checkpoint(report):
    return PaperScheduler._research_followup_checkpoint(
        "ANALYSIS_ONLY",
        ACCOUNT,
        CONFIG,
        {
            "next_run_at": NEXT_RUN_AT,
            "cursor": 1,
            "report": report,
            "observation_state": None,
        },
    )


def plain_values(value):
    yield value
    if isinstance(value, dict):
        for child in value.values():
            yield from plain_values(child)
    elif isinstance(value, list):
        for child in value:
            yield from plain_values(child)


def source_summary(entries=5, fields=8):
    return {
        "knowledge_cutoff": "2026-12-01",
        "entries": [
            {
                "evidence_ref": f"evidence-{index}",
                "kind": "DAILY_MARKET_SNAPSHOT",
                "status": "PROVIDED",
                "field_status": [
                    {
                        "field": f"field_{row}",
                        "status": "NOT_PROVIDED",
                        "limitations": [
                            "SAVED_SNAPSHOT_NOT_PROVIDED",
                            "PROVIDER_FIELD_MISSING",
                        ],
                    }
                    for row in range(fields)
                ],
                "limitations": ["SNAPSHOT_STALE"],
            }
            for index in range(entries)
        ],
    }


def test_receipt_mirrors_the_scheduler_contract():
    assert _FOLLOWUP_RECEIPT_MAX_DEPTH == _MAX_OUTCOME_DEPTH == 6
    assert _FOLLOWUP_RECEIPT_MAX_STRING == _MAX_OUTCOME_STRING == 4096
    # The scheduler allows 128 items per list (its 8192 budget is a total over
    # the whole receipt), so the receipt must stay at that per-list width.
    assert _FOLLOWUP_RECEIPT_MAX_LIST_ITEMS == 128
    assert _bounded_outcome({"rows": [index for index in range(128)]})
    with pytest.raises(PaperSchedulerError) as raised:
        _bounded_outcome({"rows": [index for index in range(129)]})
    assert raised.value.code == "PAPER_RESEARCH_OUTCOME_INVALID"


def test_mapping_proxy_and_tuple_values_are_normalized_to_plain_json_types():
    shaped = receipt({
        "status": "LIMITED_ANALYSIS",
        "next_research": MappingProxyType({
            "trading_days": ("2026-11-28", "2026-12-01"),
            "delay": MappingProxyType({"seconds": 3600, "trade_eligible": False}),
            "reason": None,
        }),
        "orders_created": 0,
    })
    assert type(shaped["next_research"]) is dict
    assert type(shaped["next_research"]["delay"]) is dict
    assert shaped["next_research"]["delay"]["seconds"] == 3600
    assert type(shaped["next_research"]["trading_days"]) is list
    assert shaped["next_research"]["trading_days"] == ["2026-11-28", "2026-12-01"]
    assert shaped["next_research"]["reason"] is None
    for value in plain_values(shaped):
        assert type(value) in {dict, list, str, int, bool, type(None)} or type(value) is float
    followup_checkpoint(shaped)


def test_over_long_receipt_string_is_truncated_with_an_explicit_marker():
    long_limitation = "L" * (_MAX_OUTCOME_STRING + 500)
    shaped = receipt({
        "status": "LIMITED_ANALYSIS",
        "limitations": ["NOT_FULL_RESEARCH", long_limitation],
    })
    limitations = shaped["limitations"]
    assert limitations[0] == "NOT_FULL_RESEARCH"
    assert len(limitations[1]) <= _MAX_OUTCOME_STRING
    assert limitations[1].endswith("...[truncated]")
    assert limitations[1].startswith("L" * 64)
    assert shaped["receipt_bounded"]["strings_truncated"] == 1
    followup_checkpoint(shaped)


def test_key_with_control_characters_is_normalized_instead_of_rejected():
    shaped = receipt({
        "status": "LIMITED_ANALYSIS",
        "research_scope": {"selected\nsymbols": ["002023.SZ"], "k" * 80: 1},
    })
    scope = shaped["research_scope"]
    assert "selectedsymbols" in scope
    assert scope["selectedsymbols"] == ["002023.SZ"]
    assert all(len(key) <= 64 for key in scope)
    assert shaped["receipt_bounded"]["keys_normalized"] == 2
    followup_checkpoint(shaped)


def test_real_shaped_source_summary_passes_the_scheduler_bounded_outcome():
    report = {
        "schema_id": "AQN-LIMITED-ANALYSIS-RESULT/1",
        "mode": "ANALYSIS_ONLY",
        "status": "LIMITED_ANALYSIS",
        "run_id": "run-receipt",
        "role_views": [
            {
                "role_id": f"role-{number}",
                "status": "COMPLETED",
                "analysis": {"summary": "s" * 500},
                "error_code": None,
                "record_id": f"record-{number}",
            }
            for number in range(5)
        ],
        "source_summary": source_summary(),
        "limitations": ["NOT_FULL_RESEARCH", "NOT_EXECUTION_QUALIFIED"],
        "trade_eligible": False,
        "hold_eligible": False,
        "orders_created": 0,
    }
    shaped = receipt(report)
    deepest = shaped["source_summary"]["entries"][1]["field_status"][0]
    # This exact row used to be depth 7 (limitations list -> string) and the
    # scheduler rejected the whole receipt for depth > 6.
    assert type(deepest["limitations"]) is str
    assert "SAVED_SNAPSHOT_NOT_PROVIDED" in deepest["limitations"]
    assert deepest["limitations"].endswith("...[compacted]")
    assert deepest["field"] == "field_0"
    assert deepest["status"] == "NOT_PROVIDED"
    assert shaped["receipt_bounded"]["values_compacted"] >= 1
    assert _bounded_outcome(shaped)
    assert len(_canonical(shaped).encode("utf-8")) <= _MAX_FOLLOWUP_REPORT_BYTES
    followup_checkpoint(shaped)


def test_scheduler_contract_is_not_widened_for_deep_or_wide_values():
    with pytest.raises(PaperSchedulerError) as deep:
        _bounded_outcome({"a": [{"b": [{"c": [{"d": ["too deep"]}]}]}]})
    assert deep.value.code == "PAPER_RESEARCH_OUTCOME_INVALID"
    with pytest.raises(PaperSchedulerError) as wide:
        _bounded_outcome({"blob": "x" * (_MAX_OUTCOME_STRING + 1)})
    assert wide.value.code == "PAPER_RESEARCH_OUTCOME_INVALID"


def test_bounded_outcome_failure_keeps_its_diagnosis_through_the_checkpoint():
    checkpoint = {
        "next_run_at": NEXT_RUN_AT,
        "cursor": 1,
        "report": {"deep": [{"a": [{"b": [{"c": ["string at depth seven"]}]}]}]},
        "observation_state": None,
    }
    with pytest.raises(PaperSchedulerError) as raised:
        PaperScheduler._research_followup_checkpoint("ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint)
    # The depth diagnosis reaches the caller unchanged (bare re-raise), instead
    # of being rewritten to SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID.
    assert raised.value.code == "PAPER_RESEARCH_OUTCOME_INVALID"
    assert "PAPER_RESEARCH_OUTCOME_INVALID" in str(raised.value)


def test_other_checkpoint_failures_still_report_checkpoint_invalid():
    oversize = {f"part{index}": "x" * _MAX_OUTCOME_STRING for index in range(17)}
    checkpoint = {
        "next_run_at": NEXT_RUN_AT,
        "cursor": 1,
        "report": oversize,
        "observation_state": None,
    }
    with pytest.raises(PaperSchedulerError) as raised:
        PaperScheduler._research_followup_checkpoint("ANALYSIS_ONLY", ACCOUNT, CONFIG, checkpoint)
    assert raised.value.code == "SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"
    assert isinstance(raised.value.__cause__, ValueError)
