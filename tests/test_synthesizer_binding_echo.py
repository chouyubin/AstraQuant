"""Regression: the synthesizer binding is rebuilt from the task, not echoed."""
from __future__ import annotations

import json

import pytest

from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import ResearchTeamError, ResearchTeamRunner


TASK = ResearchTask(
    "task-1",
    "PAPER-OBSERVED-33db5f20a97451c881f44aa2:PAPER-REV-0d0857eb4e569e4e03a67b19:0e0cd3b51e46d5fa"
    "f3754e27bee94506059b45949b845e402a6b999f22ff3f5c",
    "B@1",
    ("CN.SH.600519",),
    ("raw@1",),
    "2026-09-14T18:00:00+08:00",
    "2026-09-15T09:15:00+08:00",
    "SYNTHETIC",
)
ALLOWED = {"raw@1"}


def _resolve(value):
    assert isinstance(value, list) and value
    assert all(isinstance(item, str) and item in ALLOWED for item in value)
    return tuple(value)


def _synthesis(**overrides):
    payload = {
        "task_id": TASK.task_id,
        "snapshot_id": TASK.snapshot_id,
        "strategy_version": TASK.strategy_version,
        "intents": [{
            "instrument_id": "CN.SH.600519",
            "action": "HOLD",
            "rationale": "the supplied evidence does not justify a change",
            "evidence_refs": ["raw@1"],
            "counter_evidence_refs": [1],
            "invalidation_conditions": ["new contrary evidence"],
        }],
    }
    payload.update(overrides)
    return json.dumps(payload)


def _parse(content):
    return ResearchTeamRunner._parse_synthesis(
        content, task=TASK, allowed_refs=ALLOWED, resolve=_resolve,
    )


def test_a_typed_snapshot_id_still_yields_the_task_binding():
    """A small model dropped one hex digit from the 64-character hash."""
    original = TASK.snapshot_id
    mistyped = original[:116] + original[117:]
    assert len(mistyped) == len(original) - 1 and mistyped != original
    intents = _parse(_synthesis(snapshot_id=mistyped))
    assert [item["instrument_id"] for item in intents] == ["CN.SH.600519"]
    assert intents[0]["counter_evidence_refs"] == [1]


@pytest.mark.parametrize("key", ["task_id", "snapshot_id", "strategy_version"])
def test_a_mistyped_binding_echo_is_accepted_for_every_bound_key(key):
    intents = _parse(_synthesis(**{key: "typed-differently"}))
    assert intents[0]["action"] == "HOLD"


@pytest.mark.parametrize("key", ["task_id", "snapshot_id", "strategy_version"])
def test_a_non_string_binding_echo_still_fails_closed(key):
    with pytest.raises(ResearchTeamError) as excinfo:
        _parse(_synthesis(**{key: 17}))
    assert excinfo.value.code == "TEAM_ROLE_OUTPUT_INVALID"
    assert "task binding echo" in excinfo.value.message


def test_a_missing_binding_key_is_not_silently_accepted():
    payload = json.loads(_synthesis())
    del payload["snapshot_id"]
    with pytest.raises(ResearchTeamError) as excinfo:
        _parse(json.dumps(payload))
    assert excinfo.value.code == "TEAM_ROLE_OUTPUT_INVALID"
    assert "unexpected keys" in excinfo.value.message


def test_an_extra_key_is_still_rejected():
    payload = json.loads(_synthesis())
    payload["authority"] = "granted"
    with pytest.raises(ResearchTeamError) as excinfo:
        _parse(json.dumps(payload))
    assert "unexpected keys" in excinfo.value.message
