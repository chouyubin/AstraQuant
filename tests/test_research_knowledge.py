"""Long-term research knowledge: recall, immutability and prompt injection.

The acceptance property under test is the one the audit found missing: a lesson
written by one run must be *recalled* by a later run and actually reach the
model prompt.  ``test_prior_lesson_reaches_the_next_synthesizer_prompt`` is the
load-bearing case; the negative control next to it proves it is not vacuous.
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from aq_next.persistence.knowledge import (
    IMMUTABILITY_VIOLATION,
    KnowledgeStore,
    format_knowledge_context,
)
from aq_next.providers.budgeted import (
    EvidenceOrigin,
    ModelCompletion,
    ModelLocation,
)
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import ResearchTeamRunner


INSTRUMENT = "CN.SH.600000"
OTHER = "CN.SZ.000001"
NOW = "2026-09-14T18:01:00+08:00"
DONE = "2026-09-14T18:02:00+08:00"


# --- fixtures ----------------------------------------------------------------


def _evidence(instrument: str = INSTRUMENT) -> dict:
    entries = [
        {"evidence_ref": f"instrument:h:{instrument}", "kind": "INSTRUMENT", "instrument_id": instrument,
         "value": {"symbol": "600000.SH", "name": "浦发银行", "exchange": "SSE"}},
        {"evidence_ref": f"raw_price:h:{instrument}", "kind": "RAW_PRICE", "instrument_id": instrument,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"research_price:h:{instrument}", "kind": "RESEARCH_PRICE", "instrument_id": instrument,
         "value": {"rows": [{"trade_date": "2026-09-14", "close": "9.07", "volume": 100}]}},
        {"evidence_ref": f"calendar:h:{instrument}", "kind": "CALENDAR", "instrument_id": instrument,
         "value": {"rows": [{"trade_date": "2026-09-14"}]}},
        {"evidence_ref": f"equity_event:h:{instrument}", "kind": "EQUITY_EVENT", "instrument_id": instrument,
         "value": {"status": "NO_EVENT"}},
        {"evidence_ref": f"position:h:{instrument}", "kind": "POSITION_STATE", "instrument_id": instrument,
         "value": {"position": "FLAT", "sellable": False}},
        {"evidence_ref": f"financial:h:{instrument}", "kind": "FINANCIAL", "instrument_id": instrument,
         "value": {"reports": [{"period_end": "2026-06-30",
                                "available_at": "2026-08-30T18:01:00+08:00",
                                "fields": {"revenue": "100.00"}}]}},
    ]
    return {
        "schema": "AQN-RUNTIME-EVIDENCE/0.1",
        "snapshot_ref": "snap:r1:ctx",
        "snapshot_hash": "a" * 64,
        "knowledge_cutoff": "2026-09-14T18:00:00+08:00",
        "data_origin": "SYNTHETIC",
        "provider_id": "FIXTURE",
        "entries": entries,
    }


def _task(evidence: dict) -> ResearchTask:
    refs = tuple(entry["evidence_ref"] for entry in evidence["entries"])
    return ResearchTask(
        "t1", evidence["snapshot_ref"], "B@1", (INSTRUMENT,), refs,
        NOW, "2026-09-15T09:15:00+08:00", "SYNTHETIC",
    )


def _receipt(request_id: str, content: str) -> ModelCompletion:
    return ModelCompletion(
        request_id, content, 10, Decimal("0.01"), EvidenceOrigin.TEST_SERVER,
        ModelLocation.LOCAL, "STUB", "stub-model", False,
    )


def _binding(messages: list[dict]) -> dict:
    return json.loads(messages[1]["content"].split("\n", 1)[0])


def _respond(request_id: str, messages: list[dict], response_format: dict) -> str:
    binding = _binding(messages)
    role = binding["role_id"]
    first_ref = binding["evidence_refs"][0] if binding["evidence_refs"] else "missing"
    compact = "compact" in response_format["json_schema"]["name"]
    if role in ("market_analyst", "fundamental_analyst"):
        return json.dumps({
            "role_id": role, "instrument_id": binding["instrument_id"], "direction": "BUY",
            "rationale": f"{role} view", "evidence_refs": [first_ref],
            "invalidation_conditions": ["price moves against the thesis"],
        })
    if role == "counter_reviewer":
        if compact:
            return json.dumps({
                "role_id": "counter_reviewer", "instrument_id": binding["instrument_id"],
                "counter_items": ["claim one", "claim two"],
                "invalidation_conditions": ["counter invalidation"],
            })
        return json.dumps({
            "role_id": "counter_reviewer", "instrument_id": binding["instrument_id"],
            "items": [
                {"item_id": "c1", "claim": "claim one", "category": "MISSING_EVIDENCE",
                 "evidence_refs": [first_ref]},
                {"item_id": "c2", "claim": "claim two", "category": "STALENESS",
                 "evidence_refs": [first_ref]},
            ],
            "invalidation_conditions": ["counter invalidation"],
        })
    if role == "synthesizer":
        return json.dumps({
            "task_id": binding["task_id"], "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [
                {
                    "instrument_id": instrument_id, "action": "BUY",
                    "rationale": "synthesis of analyst and counter evidence",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence_refs": [1],
                    "invalidation_conditions": ["synthesis invalidation"],
                }
                for instrument_id in binding["instruments"]
            ],
        })
    raise AssertionError(f"unexpected role {role}")


class FakeModel:
    """Captures every prompt so a test can assert what actually reached the model."""

    def __init__(self) -> None:
        self.prompts: list[tuple[str, list[dict]]] = []

    def __call__(self, request_id: str, messages: list[dict], response_format: dict) -> ModelCompletion:
        self.prompts.append((request_id, messages))
        return _receipt(request_id, _respond(request_id, messages, response_format))

    def synthesizer_prompt(self) -> list[dict]:
        for request_id, messages in self.prompts:
            if request_id.split(":")[2] == "synthesizer":
                return messages
        raise AssertionError("no synthesizer call was made")


class StepClock:
    def __call__(self) -> str:
        return DONE


def _run(runner: ResearchTeamRunner, fake: FakeModel, *, knowledge_context=()):
    evidence = _evidence()
    return runner.run(
        task=_task(evidence), evidence=evidence,
        evidence_refs=_task(evidence).evidence_refs, complete=fake, now=NOW,
        completion_clock=StepClock(), local_projection=None,
        knowledge_context=knowledge_context,
    )


def _lesson(store: KnowledgeStore, *, run_id: str, instrument_id: str = INSTRUMENT,
            rationale: str = "earlier call", created_at: str = NOW,
            response_hash: str = "resp-1"):
    return store.record_lesson(
        run_id=run_id, instrument_id=instrument_id, response_hash=response_hash,
        snapshot_hash="a" * 64,
        strategy_version="B@1", action="BUY", rationale=rationale,
        counter_evidence=("earlier counter claim",),
        invalidation_conditions=("earlier invalidation",),
        limitations=("earlier limitation",), created_at=created_at,
    )


# --- store-level tests -------------------------------------------------------


def test_lesson_is_persisted_and_recalled(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    written = _lesson(store, run_id="TEAMRUN-1", rationale="buy the dip")

    recalled = store.recall([INSTRUMENT])

    assert [item["lesson_id"] for item in recalled] == [written.lesson_id]
    assert recalled[0]["rationale"] == "buy the dip"
    assert recalled[0]["counter_evidence"] == ["earlier counter claim"]


def test_store_survives_a_new_instance(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """Cross-session: a fresh store object over the same profile sees the lesson."""
    _lesson(KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)), run_id="TEAMRUN-1", rationale="durable")

    reopened = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)).recall([INSTRUMENT])

    assert [item["rationale"] for item in reopened] == ["durable"]


def test_replaying_the_same_lesson_is_idempotent_but_changing_it_is_rejected(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    _lesson(store, run_id="TEAMRUN-1", rationale="original")

    # identical replay is a no-op
    _lesson(store, run_id="TEAMRUN-1", rationale="original")
    assert len(store.recall([INSTRUMENT])) == 1

    # a different body under the same lesson id is an immutability violation
    with pytest.raises(ValueError) as excinfo:
        _lesson(store, run_id="TEAMRUN-1", rationale="rewritten after the fact")
    assert IMMUTABILITY_VIOLATION in str(excinfo.value)


def test_outcome_is_appended_without_rewriting_the_lesson(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    lesson = _lesson(store, run_id="TEAMRUN-1", rationale="thesis as believed at the time")

    store.record_outcome(lesson_id=lesson.lesson_id, outcome="FILLED",
                         realized_pnl="-907.00", resolved_at="2026-09-15T15:05:00+08:00")

    recalled = store.recall([INSTRUMENT])[0]
    # the original text is untouched...
    assert recalled["rationale"] == "thesis as believed at the time"
    # ...and the outcome rides alongside it
    assert recalled["outcomes"][0]["outcome"] == "FILLED"
    assert recalled["outcomes"][0]["realized_pnl"] == "-907.00"


def test_fill_outcome_key_is_immutable_across_reopen_and_distinct_same_time_fills(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store = KnowledgeStore(tmp_path, profile_lease=lease)
    lesson = _lesson(store, run_id="TEAMRUN-FILLS")
    before = store.lesson_for(run_id="TEAMRUN-FILLS", instrument_id=INSTRUMENT, response_hash="resp-1")
    assert before["lesson_id"] == lesson.lesson_id
    assert store.lesson_for(run_id="TEAMRUN-FILLS", instrument_id=INSTRUMENT, response_hash="another-answer") is None
    first = dict(lesson_id=lesson.lesson_id, outcome="FILL_CONFIRMED", resolved_at=DONE,
                 outcome_key="original-account/order/fill-1", detail={"quantity": 10, "fees": None})
    recorded = store.record_outcome(**first)
    reopened = KnowledgeStore(tmp_path, profile_lease=lease)
    assert reopened.record_outcome(**first) == recorded
    second = reopened.record_outcome(**{**first, "outcome_key": "original-account/order/fill-2"})
    assert second["outcome_id"] != recorded["outcome_id"]
    with pytest.raises(ValueError, match=IMMUTABILITY_VIOLATION):
        reopened.record_outcome(**{**first, "resolved_at": "2026-09-16T10:00:00+08:00"})
    assert len(reopened.outcomes_for(lesson.lesson_id)) == 2
    assert reopened.lesson_for(run_id="TEAMRUN-FILLS", instrument_id=INSTRUMENT, response_hash="resp-1") == before
    assert all(row["realized_pnl"] is None for row in reopened.outcomes_for(lesson.lesson_id))


def test_outcome_rejects_unknown_lesson(tmp_path, isolated_profile_lease_factory):
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    with pytest.raises(ValueError, match="KNOWLEDGE_LESSON_NOT_FOUND"):
        store.record_outcome(lesson_id="KL-missing", outcome="FILL_CONFIRMED", resolved_at=DONE,
                             outcome_key="exact-fill")
    assert store.summary() == {"lessons": 0, "outcomes": 0, "latest_lesson_at": None}


def test_a_retry_with_a_different_answer_is_a_new_lesson_not_a_collision(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """The same task re-run must not abort on the immutability guard.

    ``run_id`` derives from (task_id, snapshot, strategy) only, so a retry keeps
    the run id while the model may answer differently.  Both decisions must be
    kept: the second one is not a corrupted copy of the first.
    """
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))

    _lesson(store, run_id="TEAMRUN-SAME", rationale="first attempt", response_hash="resp-A")
    # same run id, different model answer -> must be accepted, not rejected
    _lesson(store, run_id="TEAMRUN-SAME", rationale="retry answered differently",
            response_hash="resp-B")

    rationales = {item["rationale"] for item in store.recall([INSTRUMENT])}
    assert rationales == {"first attempt", "retry answered differently"}

    # an identical replay of an already-stored decision is still a no-op
    _lesson(store, run_id="TEAMRUN-SAME", rationale="first attempt", response_hash="resp-A")
    assert len(store.recall([INSTRUMENT])) == 2


def test_recall_is_scoped_by_instrument_limit_and_run(tmp_path: Path, isolated_profile_lease_factory) -> None:
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    # distinct timestamps: "newest first" is only meaningful with a real order
    _lesson(store, run_id="TEAMRUN-1", instrument_id=INSTRUMENT, rationale="a",
            created_at="2026-09-12T18:01:00+08:00")
    _lesson(store, run_id="TEAMRUN-2", instrument_id=INSTRUMENT, rationale="b",
            created_at="2026-09-13T18:01:00+08:00")
    _lesson(store, run_id="TEAMRUN-3", instrument_id=OTHER, rationale="other",
            created_at="2026-09-14T18:01:00+08:00")

    # other instruments are not recalled
    assert {item["rationale"] for item in store.recall([INSTRUMENT])} == {"a", "b"}
    # newest first
    assert [item["rationale"] for item in store.recall([INSTRUMENT])] == ["b", "a"]
    # limit is honoured
    assert len(store.recall([INSTRUMENT], limit=1)) == 1
    # the current run is excluded so a run never recalls itself
    assert [item["rationale"] for item in store.recall([INSTRUMENT], exclude_run_id="TEAMRUN-2")] == ["a"]
    # no instruments means no history, not everything
    assert store.recall([]) == ()


def test_format_context_is_empty_without_lessons() -> None:
    assert format_knowledge_context(()) == ""
    assert format_knowledge_context([]) == ""


# --- the load-bearing injection test ----------------------------------------


def test_prior_lesson_reaches_the_next_synthesizer_prompt(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """A lesson written earlier must be recalled and injected into a later run."""
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    _lesson(store, run_id="TEAMRUN-EARLIER", rationale="MARKER-EARLIER-THESIS")

    recalled = store.recall([INSTRUMENT])
    assert recalled, "precondition: the earlier lesson must be recallable"

    fake = FakeModel()
    # a brand-new runner instance: this is a different session, not shared state
    _run(ResearchTeamRunner(), fake, knowledge_context=recalled)

    prompt = fake.synthesizer_prompt()
    binding = _binding(prompt)
    assert binding["past_lessons"], "the recalled lesson did not reach the prompt"
    assert binding["past_lessons"][0]["rationale"] == "MARKER-EARLIER-THESIS"
    # it is in the user turn the model actually reads, not just the binding
    assert "MARKER-EARLIER-THESIS" in prompt[1]["content"]


def test_without_recall_the_synthesizer_prompt_carries_no_lessons() -> None:
    """Negative control: the injection test above is not vacuous."""
    fake = FakeModel()
    _run(ResearchTeamRunner(), fake, knowledge_context=())

    binding = _binding(fake.synthesizer_prompt())
    assert binding["past_lessons"] == []


def test_recalled_history_is_visible_in_the_run_audit(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """The run record must show *whether* history was injected, not merely that it ran."""
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    _lesson(store, run_id="TEAMRUN-EARLIER")

    without = _run(ResearchTeamRunner(), FakeModel(), knowledge_context=())
    with_history = _run(
        ResearchTeamRunner(), FakeModel(), knowledge_context=store.recall([INSTRUMENT])
    )

    def synth_input_digest(result):
        return next(r for r in result.role_records if r.role_id == "synthesizer").input_digest

    # deterministic when nothing is recalled...
    assert synth_input_digest(without) == synth_input_digest(
        _run(ResearchTeamRunner(), FakeModel(), knowledge_context=())
    )
    # ...and provably different once a lesson is injected.
    assert synth_input_digest(without) != synth_input_digest(with_history)


def test_the_run_still_succeeds_with_history_present(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """Recalled context must not break the strict counter-evidence contract."""
    store = KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    _lesson(store, run_id="TEAMRUN-EARLIER")

    result = _run(ResearchTeamRunner(), FakeModel(), knowledge_context=store.recall([INSTRUMENT]))

    assert result.run_record.status == "COMPLETED"
    assert [intent.action for intent in result.intents] == ["BUY"]
    assert result.intents[0].counter_evidence  # counter evidence still consumed


# --- status exposure ---------------------------------------------------------


def test_workbench_reports_the_knowledge_store_honestly(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """An empty store is an honest zero, and a populated one reports real counts."""
    from aq_next.workbench import Workbench

    lease = isolated_profile_lease_factory(tmp_path)
    empty = Workbench(tmp_path, profile_lease=lease).status()["research_knowledge"]
    assert empty["status"] == "EMPTY"
    assert empty["lessons"] == 0

    _lesson(KnowledgeStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)), run_id="TEAMRUN-1")

    reported = Workbench(tmp_path, profile_lease=lease).status()["research_knowledge"]
    assert reported["status"] == "RECORDED"
    assert reported["lessons"] == 1
    assert reported["latest_lesson_at"] == NOW


# --- the vendor memory disconnect -------------------------------------------

def test_graph_config_declares_the_memory_log_path() -> None:
    """The vendor log is only enabled by this key; the graph does not merge defaults."""
    source = (
        Path(__file__).resolve().parents[1]
        / "src" / "aq_next" / "research" / "controlled_graph.py"
    ).read_text(encoding="utf-8")

    assert '"memory_log_path"' in source, (
        "controlled_graph must pass memory_log_path: TradingMemoryLog reads only that key, "
        "and TradingAgentsGraph(config=...) does not merge DEFAULT_CONFIG, so omitting it "
        "silently disables the vendor decision log."
    )
