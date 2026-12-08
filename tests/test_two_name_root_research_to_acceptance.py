"""Fast contract checks for the original two-name root-path diagnostic.

The diagnostic's real Scheduler fixture intentionally lands in the limited
research branch when news evidence is unavailable.  Keep its controlled model
opener faithful to that request instead of fabricating an executable decision.
"""
from __future__ import annotations

import json
from typing import Any, Mapping

from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import (
    PERSONAL_LIMITED_SYNTHESIS_SCHEMA,
    ResearchTeamRunner,
    research_team_v2_prompt,
    research_team_v2_response_format,
    validate_personal_limited_synthesis,
)


def controlled_limited_synthesis_content(request_body: Mapping[str, Any]) -> str:
    """Build a non-executable response from the exact limited-synthesis wire input."""
    messages = request_body["messages"]
    assert len(messages) == 2
    assert messages[0] == {
        "role": "system",
        "content": research_team_v2_prompt("synthesizer", limited_synthesis=True),
    }
    binding_text, evidence_text = messages[1]["content"].split("\nEvidence:\n", 1)
    binding = json.loads(binding_text)
    evidence = json.loads(evidence_text)
    assert binding["role_id"] == "synthesizer"
    assert binding["execution_authority"] is False
    assert isinstance(evidence.get("entries"), list)

    response_format = request_body["response_format"]
    assert response_format["type"] == "json_schema"
    schema_envelope = response_format["json_schema"]
    assert schema_envelope["name"] == "personal_limited_synthesis"
    schema = schema_envelope["schema"]
    required = schema["required"]
    assert schema["additionalProperties"] is False
    assert schema["properties"]["intents"]["maxItems"] == 0
    assert schema["properties"]["evidence_refs"]["maxItems"] == 1

    # Root's fixed boundary has NEWS_ANNOUNCEMENT gaps for both symbols.  The
    # response copies the request list verbatim and cites only a full bound ref.
    unavailable = binding["unavailable"]
    assert len(unavailable) == 2
    assert all(row["kind"] == "NEWS_ANNOUNCEMENT" for row in unavailable)
    assert len(binding["evidence_refs"]) >= 1
    values = {
        "schema_id": schema["properties"]["schema_id"]["enum"][0],
        "task_id": binding["task_id"],
        "snapshot_id": binding["snapshot_id"],
        "strategy_version": binding["strategy_version"],
        "intents": [],
        "summary": "News coverage remains unknown; no execution-eligible intent is supported.",
        "evidence_refs": [binding["evidence_refs"][0]],
        "unavailable": unavailable,
        "next_research": {
            "next_research_delay_seconds": 60,
            "reason": "Recheck after source coverage can be verified.",
        },
    }
    assert values["schema_id"] == PERSONAL_LIMITED_SYNTHESIS_SCHEMA
    assert list(values) == required

    # Exercise the production semantic validator as well as the transport
    # schema contract.  This prevents the slow Scheduler run from being used as
    # the first check of a fabricated synthesizer output.
    task = ResearchTask(
        task_id=binding["task_id"],
        snapshot_id=binding["snapshot_id"],
        strategy_version=binding["strategy_version"],
        instrument_ids=tuple(dict.fromkeys(row["instrument_id"] for row in unavailable)),
        evidence_refs=tuple(binding["evidence_refs"]),
        created_at="2026-11-04T16:00:00+08:00",
        expires_at="2026-11-04T17:30:00+08:00",
        data_origin="SYNTHETIC",
        decision_schema_version=2,
    )
    task_schema = research_team_v2_response_format(
        "synthesizer", task, limited_synthesis=True,
    )["json_schema"]["schema"]
    assert required == task_schema["required"]
    validated = validate_personal_limited_synthesis(
        values,
        task_id=task.task_id,
        snapshot_id=task.snapshot_id,
        strategy_version=task.strategy_version,
        unavailable=unavailable,
        evidence_refs=binding["evidence_refs"],
    )
    assert validated["unavailable"] == unavailable
    assert validated["intents"] == []
    return json.dumps(values, ensure_ascii=False, separators=(",", ":"))


def controlled_full_synthesis_content(
    request_body: Mapping[str, Any],
    plan: Mapping[str, tuple[str, int]],
) -> str:
    """Build an executable-shaped response from the exact full-synthesis request.

    This fixture is only a model-response stub. The original team parser,
    binding, rights, risk, sizing, and paper-order path remain authoritative.
    """
    messages = request_body["messages"]
    assert len(messages) == 2
    assert messages[0] == {
        "role": "system",
        "content": research_team_v2_prompt("synthesizer", compact=True),
    }
    binding_text, evidence_text = messages[1]["content"].split("\nEvidence:\n", 1)
    binding = json.loads(binding_text)
    evidence = json.loads(evidence_text)
    assert binding["role_id"] == "synthesizer"
    instruments = binding["instruments"]
    assert len(instruments) == len(set(instruments))
    assert set(plan) == set(instruments)

    response_format = request_body["response_format"]
    assert response_format["type"] == "json_schema"
    envelope = response_format["json_schema"]
    assert envelope["name"] == "aq_team_role_synthesis"
    schema = envelope["schema"]
    assert schema["additionalProperties"] is False
    assert schema["required"] == [
        "task_id", "snapshot_id", "strategy_version", "intents", "next_research",
    ]
    intent_schema = schema["properties"]["intents"]["items"]
    assert intent_schema["required"] == [
        "instrument_id", "action", "rationale", "evidence_refs",
        "counter_evidence_refs", "invalidation_conditions", "target_weight_bps",
    ]
    assert "next_research" in schema["properties"]

    evidence_for: dict[str, str] = {}
    for row in evidence["entries"]:
        symbol, ref = row.get("instrument_id"), row.get("evidence_ref")
        if symbol in instruments and isinstance(ref, str):
            evidence_for.setdefault(symbol, ref)
    counter_for: dict[str, int] = {}
    for row in binding["prior"]["counter_items"]:
        symbol, index = row.get("instrument_id"), row.get("index")
        if symbol in instruments and type(index) is int and index > 0:
            counter_for.setdefault(symbol, index)
    assert set(evidence_for) == set(instruments)
    assert set(counter_for) == set(instruments)

    values = {
        "task_id": binding["task_id"],
        "snapshot_id": binding["snapshot_id"],
        "strategy_version": binding["strategy_version"],
        "intents": [{
            "instrument_id": symbol,
            "action": plan[symbol][0],
            "rationale": "Controlled fixture input for original Paper-path verification.",
            "evidence_refs": [evidence_for[symbol]],
            "counter_evidence_refs": [counter_for[symbol]],
            "invalidation_conditions": ["new source evidence"],
            "target_weight_bps": plan[symbol][1],
        } for symbol in instruments],
        "next_research": {
            "next_research_delay_seconds": 3600,
            "reason": "Recheck the next scheduled research window.",
        },
    }
    assert list(values) == schema["required"]
    assert all(list(item) == intent_schema["required"] for item in values["intents"])

    # Run the production semantic parser at fixture speed, using the exact
    # request-local aliases and per-symbol refs. The real root run still
    # repeats this with the original task refs and alias resolver.
    task = ResearchTask(
        task_id=binding["task_id"], snapshot_id=binding["snapshot_id"],
        strategy_version=binding["strategy_version"], instrument_ids=tuple(instruments),
        evidence_refs=tuple(dict.fromkeys(evidence_for.values())),
        created_at="2026-11-04T16:00:00+08:00", expires_at="2026-11-04T17:30:00+08:00",
        data_origin="SYNTHETIC", decision_schema_version=2,
    )
    allowed: dict[str, set[str]] = {symbol: set() for symbol in instruments}
    for row in evidence["entries"]:
        if row.get("instrument_id") in allowed and isinstance(row.get("evidence_ref"), str):
            allowed[row["instrument_id"]].add(row["evidence_ref"])
    for role_rows in binding["prior"].values():
        if not isinstance(role_rows, list):
            continue
        for row in role_rows:
            symbol = row.get("instrument_id") if isinstance(row, Mapping) else None
            if symbol not in allowed:
                continue
            for ref in row.get("evidence_refs", ()):
                if isinstance(ref, str):
                    allowed[symbol].add(ref)
    parsed = ResearchTeamRunner._parse_synthesis(
        json.dumps(values, ensure_ascii=False, separators=(",", ":")),
        task=task,
        allowed_refs=allowed,
        resolve=lambda refs: tuple(refs) if isinstance(refs, list) else (),
        strict_v2=True,
    )
    assert [item["instrument_id"] for item in parsed] == instruments
    return json.dumps(values, ensure_ascii=False, separators=(",", ":"))


def test_controlled_limited_synthesis_uses_exact_root_schema_order_and_evidence():
    symbols = ("CN.SZ.000001", "CN.SH.600000")
    evidence_refs = ("evidence:full:sz", "evidence:full:sh")
    task = ResearchTask(
        task_id="root-two-name-synthetic-task",
        snapshot_id="root-two-name-synthetic-snapshot",
        strategy_version="controlled-strategy",
        instrument_ids=symbols,
        evidence_refs=evidence_refs,
        created_at="2026-11-04T16:00:00+08:00",
        expires_at="2026-11-04T17:30:00+08:00",
        data_origin="SYNTHETIC",
        decision_schema_version=2,
    )
    binding = {
        "role_id": "synthesizer",
        "task_id": task.task_id,
        "snapshot_id": task.snapshot_id,
        "strategy_version": task.strategy_version,
        "evidence_refs": list(evidence_refs),
        "unavailable": [
            {"instrument_id": symbols[0], "kind": "NEWS_ANNOUNCEMENT"},
            {"instrument_id": symbols[1], "kind": "NEWS_ANNOUNCEMENT"},
        ],
        "execution_authority": False,
    }
    request_body = {
        "messages": [
            {"role": "system", "content": research_team_v2_prompt(
                "synthesizer", limited_synthesis=True,
            )},
            {"role": "user", "content": json.dumps(binding) + "\nEvidence:\n" + json.dumps({
                "data_origin": "SYNTHETIC",
                "entries": [{"evidence_ref": "E1", "instrument_id": symbols[0]},
                            {"evidence_ref": "E2", "instrument_id": symbols[1]}],
            })},
        ],
        "response_format": research_team_v2_response_format(
            "synthesizer", task, limited_synthesis=True,
        ),
    }
    output = json.loads(controlled_limited_synthesis_content(request_body))
    assert set(output) == set(request_body["response_format"]["json_schema"]["schema"]["required"])
    assert output["unavailable"] == binding["unavailable"]
    assert output["evidence_refs"] == [evidence_refs[0]]
    assert output["intents"] == []


def test_controlled_full_synthesis_uses_exact_root_schema_order_and_evidence():
    symbols = ("CN.SZ.000001", "CN.SH.600000")
    task = ResearchTask(
        task_id="root-two-name-full-task",
        snapshot_id="root-two-name-full-snapshot",
        strategy_version="controlled-strategy",
        instrument_ids=symbols,
        evidence_refs=("E1", "E2", "E3", "E4"),
        created_at="2026-11-04T16:00:00+08:00",
        expires_at="2026-11-04T17:30:00+08:00",
        data_origin="SYNTHETIC",
        decision_schema_version=2,
    )
    request_body = {
        "messages": [
            {"role": "system", "content": research_team_v2_prompt("synthesizer", compact=True)},
            {"role": "user", "content": json.dumps({
                "role_id": "synthesizer",
                "task_id": task.task_id,
                "snapshot_id": task.snapshot_id,
                "strategy_version": task.strategy_version,
                "instruments": list(symbols),
                "evidence_refs": list(task.evidence_refs),
                "prior": {
                    "market_analyst": [{"instrument_id": symbol, "evidence_refs": [f"E{i}"]}
                                        for i, symbol in enumerate(symbols, 1)],
                    "counter_items": [
                        {"index": 1, "instrument_id": symbols[0], "claim": "counter one"},
                        {"index": 2, "instrument_id": symbols[1], "claim": "counter two"},
                    ],
                },
                "past_lessons": [],
            }) + "\nEvidence:\n" + json.dumps({
                "data_origin": "SYNTHETIC",
                "entries": [
                    {"evidence_ref": "E1", "instrument_id": symbols[0]},
                    {"evidence_ref": "E2", "instrument_id": symbols[1]},
                ],
            })},
        ],
        "response_format": research_team_v2_response_format(
            "synthesizer", task, compact=True, limited_synthesis=False,
        ),
    }
    output = json.loads(controlled_full_synthesis_content(
        request_body, {symbols[0]: ("BUY", 250), symbols[1]: ("BUY", 250)},
    ))
    assert list(output) == request_body["response_format"]["json_schema"]["schema"]["required"]
    assert [row["instrument_id"] for row in output["intents"]] == list(symbols)
    assert [row["counter_evidence_refs"] for row in output["intents"]] == [[1], [2]]
