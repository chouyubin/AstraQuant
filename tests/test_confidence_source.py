"""The confidence number must never travel without its origin.

Three different things reach a reader as one number:

* ``ReplayResearchEngine`` returns three constants chosen with its bias rule
  (0.78 / 0.72 / 0.58) - a deterministic fixed score;
* ``TradingAgentsResearchAdapter`` passes through the graph's own claim, which
  is not calibrated;
* the same adapter substitutes 0.50 when the graph declares nothing, which is
  the adapter's constant and carries no information from the model.

The adapter used to record both of the latter as ``graph_or_adapter_default``,
and the workbench published only the value, so a reader could not tell a
deterministic constant from a model statement and could read either as a
probability.  These tests pin the separation, and pin that an unparseable claim
is rejected as a ``ValueError`` (``Decimal()`` raises ``decimal.InvalidOperation``,
an ``ArithmeticError`` that is not a ``ValueError`` and used to escape).
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from aq_next.research.engine import ReplayResearchEngine, TradingAgentsResearchAdapter
from aq_next.research.graph_records import GraphResearchRecord, GraphResearchRecordStore
from aq_next.workbench import Workbench

FIXED_SCORE = "DETERMINISTIC_FIXED_SCORE"
MODEL_DECLARED = "MODEL_DECLARED"
ADAPTER_DEFAULT = "ADAPTER_DEFAULT"

GRAPH_STATE = {
    "company_of_interest": "600000.SH",
    "trade_date": "2026-09-12",
    "market_report": "market",
    "sentiment_report": "sentiment",
    "news_report": "news",
    "fundamentals_report": "fundamentals",
    "investment_debate_state": {"bull_history": "bull", "bear_history": "bear"},
    "final_trade_decision": "BUY",
}


def _adapter_decision(**overrides):
    state = {**GRAPH_STATE, **overrides}
    return TradingAgentsResearchAdapter().from_graph_state(
        state, instrument_id="CN.SH.600000", dataset_revision_id="DSR-TEST", as_of_time="2026-09-12T15:00:00+08:00"
    )


def _snapshot():
    return SimpleNamespace(snapshot_id="SNP-1", content_hash="hash-1", revision_id="DSR-TEST")


# --- the two producers declare different sources ---------------------------------


def test_the_replay_engine_declares_a_deterministic_fixed_score() -> None:
    decision = ReplayResearchEngine().run("600519.SH")
    assert decision.model_manifest["confidence_source"] == FIXED_SCORE
    assert decision.model_manifest["mode"] == "LOCAL_REPLAY_DETERMINISTIC"


def test_the_replay_engine_scores_are_constants_not_calibrated_claims() -> None:
    """The three scores are the bias rule's constants, one per bias."""
    engine = ReplayResearchEngine()
    observed = {}
    for symbol in ("600519.SH", "000001.SZ"):
        decision = engine.run(symbol)
        observed[decision.action_bias.value] = decision.confidence
    # The rule is deterministic: re-running gives the identical value.
    assert engine.run("600519.SH").confidence == observed[engine.run("600519.SH").action_bias.value]
    for confidence in observed.values():
        assert confidence in {Decimal("0.78"), Decimal("0.72"), Decimal("0.58")}


def test_a_model_declared_confidence_is_labelled_model_declared() -> None:
    decision = _adapter_decision(confidence="0.71")
    assert decision.confidence == Decimal("0.71")
    assert decision.model_manifest["confidence_source"] == MODEL_DECLARED


def test_an_absent_confidence_is_labelled_an_adapter_default() -> None:
    decision = _adapter_decision()
    assert decision.confidence == Decimal("0.50")
    assert decision.model_manifest["confidence_source"] == ADAPTER_DEFAULT


def test_an_empty_confidence_is_treated_as_absent_not_as_a_declaration() -> None:
    decision = _adapter_decision(confidence="   ")
    assert decision.confidence == Decimal("0.50")
    assert decision.model_manifest["confidence_source"] == ADAPTER_DEFAULT


def test_the_two_adapter_sources_never_share_a_name() -> None:
    declared = _adapter_decision(confidence="0.50")
    defaulted = _adapter_decision()
    # Same number, different origin: the source is what separates them.
    assert declared.confidence == defaulted.confidence
    assert declared.model_manifest["confidence_source"] != defaulted.model_manifest["confidence_source"]


# --- an unparseable claim is rejected as a ValueError ----------------------------


@pytest.mark.parametrize("bad", ["high", "nan", "Infinity", "-Infinity", "2.0", "0", "-1"])
def test_an_unusable_confidence_is_rejected_as_a_value_error(bad: str) -> None:
    """An empty or blank claim is *absent* (see the test above), not invalid;
    everything else that is not a finite number in (0, 1] is rejected."""
    with pytest.raises(ValueError, match="INVALID_CONFIDENCE"):
        _adapter_decision(confidence=bad)


def test_the_rejection_is_not_a_decimal_arithmetic_error() -> None:
    """``decimal.InvalidOperation`` is an ArithmeticError, so it is not caught
    by callers that handle ValueError.  It must not escape the adapter."""
    from decimal import InvalidOperation

    try:
        _adapter_decision(confidence="not-a-number")
    except ValueError:
        return
    except InvalidOperation as exc:  # pragma: no cover - the regression
        pytest.fail(f"the adapter leaked decimal.InvalidOperation: {exc}")
    pytest.fail("the adapter accepted a non-numeric confidence")


# --- the workbench publishes the source next to the value ------------------------


def _workbench_with(tmp_path: Path, decision, *, isolated_profile_lease_factory) -> Workbench:
    store = GraphResearchRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    store.put(
        GraphResearchRecord.from_decision(
            snapshot=_snapshot(), decision=decision, graph_evidence={"execution": "TRADINGAGENTS_GRAPH"}
        )
    )
    return Workbench(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))


def test_the_workbench_publishes_the_confidence_source_beside_the_value(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    workbench = _workbench_with(tmp_path, _adapter_decision(confidence="0.71"), isolated_profile_lease_factory=isolated_profile_lease_factory)
    record = workbench._strategy_context()["graph_record"]
    assert record["confidence"] == "0.71"
    assert record["confidence_source"] == MODEL_DECLARED


def test_the_workbench_distinguishes_a_fixed_score_from_a_model_claim(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    fixed = _workbench_with(tmp_path / "fixed", ReplayResearchEngine().run("600519.SH"), isolated_profile_lease_factory=isolated_profile_lease_factory)
    model = _workbench_with(tmp_path / "model", _adapter_decision(confidence="0.78"), isolated_profile_lease_factory=isolated_profile_lease_factory)
    fixed_record = fixed._strategy_context()["graph_record"]
    model_record = model._strategy_context()["graph_record"]
    assert fixed_record["confidence"] == model_record["confidence"] == "0.78"
    assert fixed_record["confidence_source"] == FIXED_SCORE
    assert model_record["confidence_source"] == MODEL_DECLARED


def test_the_workbench_admits_an_undeclared_source(tmp_path: Path, *, isolated_profile_lease_factory) -> None:
    """A record whose manifest carries no source must say so."""
    decision = _adapter_decision(confidence="0.71")
    stripped = type(decision)(
        **{
            **{field: getattr(decision, field) for field in decision.__dataclass_fields__},
            "model_manifest": {"framework": "TradingAgents"},
        }
    )
    workbench = _workbench_with(tmp_path, stripped, isolated_profile_lease_factory=isolated_profile_lease_factory)
    record = workbench._strategy_context()["graph_record"]
    assert record["confidence_source"] == "UNSPECIFIED"
