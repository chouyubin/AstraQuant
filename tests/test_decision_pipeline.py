from dataclasses import asdict, replace
import json
import pytest

from aq_next.research.decision_pipeline import (
    ResearchTask,
    ResearchFailure,
    parse_intents,
    research,
    research_response_format,
    compact_research_response_format,
    research_intent_payload,
    research_task_payload,
)


TASK = ResearchTask("task-1", "snapshot-1", "B@1", ("CN.SH.600519",), ("raw@1", "financials@1"),
                    "2026-09-14T18:00:00+08:00", "2026-09-15T09:15:00+08:00", "SYNTHETIC")


def response(action="HOLD"):
    return dict(task_id=TASK.task_id, snapshot_id=TASK.snapshot_id, strategy_version=TASK.strategy_version,
                intents=[dict(instrument_id=TASK.instrument_ids[0], action=action, rationale="利润改善但估值存在风险",
                              evidence_refs=["financials@1"], counter_evidence=["经营现金流可能不足"],
                              invalidation_conditions=["新的财报推翻当前盈利假设"])])


def parse(payload, at="2026-09-14T18:01:00+08:00"):
    return parse_intents(json.dumps(payload), TASK, completed_at=at, model_origin="TEST_SERVER")


def _v2_task():
    return replace(TASK, decision_schema_version=2)


def _v2_response(action="HOLD", target_weight_bps=0):
    payload = response(action)
    payload["intents"][0]["target_weight_bps"] = target_weight_bps
    return payload


@pytest.mark.parametrize("action", ["BUY", "ADD", "REDUCE", "EXIT", "HOLD"])
def test_all_product_intents_are_supported_without_quantity_authority(action):
    intent = parse(response(action))[0]
    assert intent.action == action and intent.data_origin == "SYNTHETIC"
    assert not hasattr(intent, "quantity")


@pytest.mark.parametrize("field,value", [("quantity", 100), ("approved", True), ("account", "paper"), ("risk", "override")])
def test_model_cannot_expand_its_schema(field, value):
    raw = response(); raw["intents"][0][field] = value
    with pytest.raises(ResearchFailure, match="SCHEMA"):
        parse(raw)


def test_future_late_and_wrong_snapshot_results_are_rejected():
    with pytest.raises(ResearchFailure, match="STALE"):
        parse(response(), "2026-09-15T09:15:00+08:00")
    raw = response(); raw["snapshot_id"] = "a-different-snapshot"
    with pytest.raises(ResearchFailure, match="BINDING"):
        parse(raw)
    raw = response(); raw["intents"][0]["evidence_refs"] = ["invented@1"]
    with pytest.raises(ResearchFailure, match="OUT_OF_SCOPE"):
        parse(raw)


def test_model_failure_is_never_changed_to_hold():
    def broken(_): raise RuntimeError("network failed")
    with pytest.raises(ResearchFailure, match="MODEL_FAILED"):
        research(TASK, {"data": "untrusted"}, complete=broken,
                 clock=lambda: "2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER")


def test_duplicate_json_and_omitted_counterevidence_rejected():
    text = json.dumps(response()).replace('"task_id":', '"task_id":"duplicate","task_id":')
    with pytest.raises(ResearchFailure, match="DUPLICATE"):
        parse_intents(text, TASK, completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER")
    raw = response(); raw["intents"][0]["counter_evidence"] = []
    with pytest.raises(ResearchFailure, match="COUNTER_EVIDENCE"):
        parse(raw)


def test_future_task_rejected_before_model_budget_is_used():
    calls = []
    with pytest.raises(ResearchFailure, match="STALE_TASK"):
        research(TASK, {}, complete=lambda messages: calls.append(messages),
                 clock=lambda: "2026-09-14T17:00:00+08:00", model_origin="TEST_SERVER")
    assert not calls


def test_response_format_is_strict_and_bound_to_the_task():
    response_format = research_response_format(TASK)
    assert response_format["type"] == "json_schema"
    schema = response_format["json_schema"]["schema"]
    assert schema["additionalProperties"] is False
    assert schema["properties"]["task_id"] == {"const": TASK.task_id}
    intents = schema["properties"]["intents"]
    assert intents["minItems"] == intents["maxItems"] == 1
    properties = intents["items"]["properties"]
    assert properties["instrument_id"] == {"enum": list(TASK.instrument_ids)}
    assert properties["evidence_refs"]["items"] == {"enum": list(TASK.evidence_refs)}
    assert properties["counter_evidence"]["minItems"] == 1
    assert properties["invalidation_conditions"]["minItems"] == 1


@pytest.mark.parametrize("action", [[], {}, None, 1])
def test_invalid_action_type_remains_in_research_failure_domain(action):
    with pytest.raises(ResearchFailure, match="ACTION_INVALID"):
        parse(response(action))


def test_v1_asdict_and_versioned_payload_helpers_omit_all_new_default_fields():
    legacy_intent = parse(response())[0]
    assert "decision_schema_version" not in asdict(TASK)
    assert "decision_schema_version" not in asdict(legacy_intent)
    assert "target_weight_bps" not in asdict(legacy_intent)
    assert research_task_payload(TASK) == asdict(TASK)
    assert research_intent_payload(legacy_intent) == asdict(legacy_intent)


def test_v1_canonical_intent_json_remains_legacy_shape_and_bytes():
    from aq_next.research.decision_pipeline import canonical_intent_payload

    intent = response()["intents"][0]
    encoded = canonical_intent_payload(task=TASK, intents=[intent])
    assert encoded == (
        '{"intents": [{"action": "HOLD", "counter_evidence": ["经营现金流可能不足"], '
        '"evidence_refs": ["financials@1"], "instrument_id": "CN.SH.600519", '
        '"invalidation_conditions": ["新的财报推翻当前盈利假设"], "rationale": '
        '"利润改善但估值存在风险"}], "snapshot_id": "snapshot-1", '
        '"strategy_version": "B@1", "task_id": "task-1"}'
    )


def test_v2_full_and_compact_schemas_require_a_bounded_integer_weight():
    task = _v2_task()
    for response_format in (research_response_format(task), compact_research_response_format(task)):
        schema = response_format["json_schema"]["schema"]
        intent = schema["properties"]["intents"]["items"]
        assert "target_weight_bps" in intent["required"]
        assert intent["properties"]["target_weight_bps"] == {
            "type": "integer", "minimum": 0, "maximum": 10_000,
        }
    legacy = research_response_format(TASK)["json_schema"]["schema"]["properties"]["intents"]["items"]
    assert "target_weight_bps" not in legacy["properties"]
    assert "target_weight_bps" not in legacy["required"]


@pytest.mark.parametrize(
    "action,weight",
    [("BUY", 1), ("ADD", 10_000), ("EXIT", 0), ("HOLD", 5_000)],
)
def test_v2_parser_preserves_trusted_contract_version_and_target(action, weight):
    task = _v2_task()
    parsed = parse_intents(
        json.dumps(_v2_response(action, weight)), task,
        completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
    )[0]
    assert parsed.decision_schema_version == 2
    assert parsed.target_weight_bps == weight
    assert research_task_payload(task)["decision_schema_version"] == 2
    assert research_intent_payload(parsed)["decision_schema_version"] == 2


@pytest.mark.parametrize("weight", [True, 1.0, "100", -1, 10_001, None])
def test_v2_parser_rejects_non_integer_or_out_of_range_weights(weight):
    payload = _v2_response("HOLD", weight)
    with pytest.raises(ResearchFailure, match="TARGET_WEIGHT_BPS_INVALID"):
        parse_intents(
            json.dumps(payload), _v2_task(),
            completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        )


@pytest.mark.parametrize(
    "action,weight",
    [("BUY", 0), ("ADD", 0), ("EXIT", 1), ("EXIT", 10_000)],
)
def test_v2_action_and_target_weight_constraints(action, weight):
    with pytest.raises(ResearchFailure, match="TARGET_WEIGHT_ACTION_MISMATCH"):
        parse_intents(
            json.dumps(_v2_response(action, weight)), _v2_task(),
            completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        )


def test_v2_parser_rejects_missing_unknown_and_model_selected_version_fields():
    payload = _v2_response()
    del payload["intents"][0]["target_weight_bps"]
    with pytest.raises(ResearchFailure, match="INTENT_SCHEMA_INVALID"):
        parse_intents(
            json.dumps(payload), _v2_task(),
            completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        )
    payload = _v2_response()
    payload["intents"][0]["quantity"] = 100
    with pytest.raises(ResearchFailure, match="INTENT_SCHEMA_INVALID"):
        parse_intents(
            json.dumps(payload), _v2_task(),
            completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        )
    payload = _v2_response()
    payload["decision_schema_version"] = 2
    with pytest.raises(ResearchFailure, match="MODEL_SCHEMA_INVALID"):
        parse_intents(
            json.dumps(payload), _v2_task(),
            completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        )


def test_v2_research_alias_remap_keeps_weight_and_version():
    task = replace(TASK, evidence_refs=("E1",), decision_schema_version=2)
    output = json.dumps({
        "task_id": task.task_id, "snapshot_id": task.snapshot_id,
        "strategy_version": task.strategy_version,
        "intents": [{**response()["intents"][0], "evidence_refs": ["E1"], "target_weight_bps": 3200}],
    })
    result = research(
        task, {"entries": []}, complete=lambda _messages: output,
        clock=lambda: "2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        evidence_ref_aliases={"E1": "full-ref@1"},
    )
    assert result[0].evidence_refs == ("full-ref@1",)
    assert result[0].decision_schema_version == 2
    assert result[0].target_weight_bps == 3200


def test_v2_canonical_model_payload_carries_weight_but_never_the_version():
    from aq_next.research.decision_pipeline import canonical_intent_payload

    task = _v2_task()
    item = {**response()["intents"][0], "target_weight_bps": 2500}
    encoded = canonical_intent_payload(task=task, intents=[item])
    payload = json.loads(encoded)
    assert payload["intents"][0]["target_weight_bps"] == 2500
    assert "decision_schema_version" not in payload
    assert "decision_schema_version" not in payload["intents"][0]


def test_v2_parser_rejects_truncated_multi_instrument_results():
    task = replace(
        _v2_task(),
        instrument_ids=("CN.SH.600519", "CN.SZ.000001"),
    )
    payload = _v2_response("HOLD", 0)
    with pytest.raises(ResearchFailure, match="INCOMPLETE_RESEARCH"):
        parse_intents(
            json.dumps(payload), task,
            completed_at="2026-09-14T18:01:00+08:00", model_origin="TEST_SERVER",
        )
