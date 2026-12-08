from copy import deepcopy
import json

from aq_next.home_conversation import (
    RISK_RESPONSE_CONTRACT,
    build_home_account_context,
    build_home_configuration_context,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import (
    StrategyWorkspaceStore,
    _home_generic_context_guidance,
)


def context(**changes):
    # Server DTO shapes from Ledger.snapshot, Workbench.summary and the original
    # RuntimeResearchResult payload. Values are controlled fixtures, not market evidence.
    args = dict(account_id="paper-a", strategy_version="strategy@2", configuration_digest="c" * 64,
                ledger_snapshot={"account_id": "paper-a", "version": 3, "cash": "1000.00",
                                 "available_cash": "900.00", "realized_pnl": "-10.00",
                                 "orders": {"DO_NOT_FORWARD_ORDER_ID": {
                                     "state": "FILLED", "private": "DO_NOT_FORWARD_ORDER_DETAILS",
                                 }},
                                 "lots": [{"instrument_id": "CN.SH.600000", "quantity": 100,
                                           "cost": "100.00", "sellable_date": "2026-10-30"}]},
                snapshot_summaries=[{"snapshot_id": "stored", "content_hash": "a" * 64,
                                     "revision_id": "revision", "origin": "OBSERVED_FREE",
                                     "source_provider_id": "RECORDED_PROVIDER", "status": "READY",
                                     "cutoff": "2026-10-29T15:00:00+08:00",
                                     "real_data_eligible": True, "research_eligible": True}],
                research_context={"latest_runtime_result": {
                    "result_id": "result-one", "task": {"task_id": "task-one", "strategy_version": "strategy@1",
                                                           "snapshot_id": "composite-reference", "data_origin": "OBSERVED_FREE"},
                    "provenance": {"snapshot_content_hash": "a" * 64, "data_origin": "OBSERVED_FREE",
                                   "snapshot_ref": "composite-reference", "model_origin": "USER_CONFIGURED_REMOTE"},
                    "intents": [{"instrument_id": "CN.SH.600000", "action": "HOLD", "rationale": "recorded analysis"}],
                    "acceptable_for_paper": True}}, synthetic_session=False)
    args.update(changes)
    return args


def test_home_context_projects_same_account_funds_and_saved_metadata_without_new_authority():
    args = context()
    args["snapshot_summaries"][0]["raw_prices"] = [{"close": "DO_NOT_SEND_RAW_MARKET"}]
    args["ledger_snapshot"]["private_material"] = "DO_NOT_FORWARD_EXTRA"
    before = deepcopy(args)
    result = build_home_account_context(**args)
    assert args == before
    assert result["ledger"]["cash"] == "1000.00"
    assert result["ledger"]["funds_and_fills"] == "SIMULATED"
    assert result["ledger"]["order_count"] == 1
    assert "orders" not in result["ledger"]
    assert "LEDGER_ORDERS_UNAVAILABLE" not in result["missing_fields"]
    assert result["ledger"]["positions"][0]["quantity"] == 100
    saved = result["data_inventory"]["snapshots"][0]
    assert saved["source_provider_id"] == "RECORDED_PROVIDER"
    assert saved["cutoff"] == "2026-10-29T15:00:00+08:00"
    assert result["data_inventory"]["model_input_authorized"] is None
    assert result["current_market_freshness"] == "UNKNOWN"
    research = result["research_context"]["latest_runtime_result"]
    assert research["recorded_intents"][0]["rationale"] == "recorded analysis"
    assert research["strategy_version"] == "strategy@1"
    assert research["execution_authority"] is False
    encoded = json.dumps(result)
    assert "DO_NOT_SEND_RAW_MARKET" not in encoded and "DO_NOT_FORWARD_EXTRA" not in encoded
    assert "DO_NOT_FORWARD_ORDER_ID" not in encoded and "DO_NOT_FORWARD_ORDER_DETAILS" not in encoded
    assert "acceptable_for_paper" not in encoded


def test_home_context_rejects_cross_account_ledger_and_preserves_unknowns():
    args = context(
        ledger_snapshot={"account_id": "paper-b", "version": 3, "cash": "777.00", "orders": {"other-order": {}}},
        configuration_digest="not-a-digest", snapshot_summaries=[],
    )
    args["research_context"]["latest_runtime_result"]["account_id"] = "paper-b"
    result = build_home_account_context(**args)
    assert result["ledger"]["status"] == "UNAVAILABLE"
    assert result["ledger"]["cash"] is None and result["ledger"]["position_lot_count"] is None
    assert result["ledger"]["order_count"] is None
    assert result["account"]["configuration_digest"] is None
    assert not result["research_context"]
    assert "LEDGER_ACCOUNT_MISMATCH" in result["missing_fields"]
    assert "RESEARCH_ACCOUNT_MISMATCH" in result["missing_fields"]
    assert "777.00" not in json.dumps(result)
    assert "IFIND" not in json.dumps(result)


def test_home_context_counts_empty_orders_and_preserves_missing_or_invalid_orders():
    args = context()
    ledger = args["ledger_snapshot"]
    ledger["orders"] = {}
    result = build_home_account_context(**args)
    assert result["ledger"]["order_count"] == 0
    assert "LEDGER_ORDERS_UNAVAILABLE" not in result["missing_fields"]

    for malformed in (None, [], {"order": None}, {1: {}}, {" ": {}}):
        ledger["orders"] = malformed
        result = build_home_account_context(**args)
        assert result["ledger"]["order_count"] is None
        assert "LEDGER_ORDERS_UNAVAILABLE" in result["missing_fields"]

    del ledger["orders"]
    result = build_home_account_context(**args)
    assert result["ledger"]["order_count"] is None
    assert "LEDGER_ORDERS_UNAVAILABLE" in result["missing_fields"]

    ledger["orders"] = {}
    ledger["version"] = True
    result = build_home_account_context(**args)
    assert result["ledger"]["order_count"] is None
    assert "LEDGER_UNAVAILABLE" in result["missing_fields"]


def test_home_context_excludes_synthetic_and_unknown_conclusions():
    for mode in ("session", "snapshot", "provenance", "model", "unknown"):
        args = context()
        record = args["research_context"]["latest_runtime_result"]
        if mode == "session":
            args["synthetic_session"] = True
        elif mode == "snapshot":
            args["snapshot_summaries"][0]["origin"] = "SYNTHETIC"
        elif mode == "provenance":
            record["provenance"]["data_origin"] = "SYNTHETIC"
        elif mode == "model":
            record["provenance"]["model_origin"] = "TEST_SERVER"
        else:
            args["snapshot_summaries"] = []
            record["provenance"].pop("data_origin")
            record["task"].pop("data_origin")
        result = build_home_account_context(**args)
        research = result["research_context"]["latest_runtime_result"]
        assert research["record_id"] == "result-one"
        assert research["evidence_status"] == ("UNVERIFIED" if mode == "unknown" else "EXCLUDED_SYNTHETIC")
        assert "recorded_intents" not in research
        assert "recorded analysis" not in json.dumps(result)


def test_home_context_graph_needs_original_source_identity_and_drops_failed_conclusions():
    graph = {"record_id": "graph-one", "status": "COMPLETED", "snapshot_hash": "a" * 64,
             "instrument_id": "CN.SH.600000", "bull_thesis": "original saved thesis"}
    result = build_home_account_context(**context(research_context={"graph_record": graph}))
    assert result["research_context"]["graph_record"]["recorded_summary"]["bull_thesis"] == "original saved thesis"
    for change in ({"snapshot_hash": "b" * 64}, {"status": "FAILED"}):
        changed = {**graph, **change}
        result = build_home_account_context(**context(research_context={"graph_record": changed}))
        assert "recorded_summary" not in result["research_context"]["graph_record"]


def test_home_context_bounds_collections_and_does_not_turn_missing_positions_into_empty_account():
    args = context()
    args["ledger_snapshot"]["lots"] *= 20
    args["snapshot_summaries"] *= 10
    args["research_context"]["latest_runtime_result"]["intents"] *= 10
    result = build_home_account_context(**args)
    assert len(result["ledger"]["positions"]) == 12
    assert result["ledger"]["position_lot_count"] == 20 and result["ledger"]["positions_truncated"]
    assert len(result["data_inventory"]["snapshots"]) == 8 and result["data_inventory"]["snapshots_truncated"]
    assert len(result["research_context"]["latest_runtime_result"]["recorded_intents"]) == 3
    args["ledger_snapshot"]["lots"] = None
    args["ledger_snapshot"]["cash"] = None
    result = build_home_account_context(**args)
    assert result["ledger"]["position_lot_count"] is None and result["ledger"]["cash"] is None
    assert "LEDGER_POSITIONS_UNAVAILABLE" in result["missing_fields"]


def _configured_inspection(**changes):
    body = {
        "status": "CONFIGURED",
        "account_id": "paper-a",
        "digest": "c" * 64,
        "strategy_version": "strategy@2",
        "initial_cash": "100000.00",
        "max_position_lots": 5,
        "max_cash_fraction": "0.20",
        "model_name": "DO_NOT_FORWARD_MODEL_NAME",
        "model_endpoint": "https://private.invalid/DO_NOT_FORWARD_ENDPOINT",
        "api_key": "DO_NOT_FORWARD_SECRET",
        "symbols": ["DO_NOT_FORWARD_UNIVERSE"],
    }
    body.update(changes)
    return {"status": "CONFIGURED", "configuration": body}


def test_home_configuration_context_projects_bound_allowlist_and_configured_units():
    result = build_home_configuration_context(
        configuration=_configured_inspection(),
        account_id="paper-a",
        configuration_digest="c" * 64,
        strategy_version="strategy@2",
    )
    assert result["status"] == "CONFIGURED"
    assert result["scope"] == "ACCOUNT_CONFIGURED_ENVELOPE_ONLY"
    assert result["account_id"] == "paper-a"
    assert result["configuration_digest"] == "c" * 64
    assert result["configured_strategy_version"] == "strategy@2"
    assert result["strategy_version_matches_configuration"] is True
    assert result["initial_cash"] == "100000.00"
    assert result["max_position_lots"] == 5
    assert result["max_position_lots_unit"] == "BOARD_TRADING_LOTS_PER_INSTRUMENT"
    assert result["max_cash_fraction"] == "0.20"
    assert result["max_cash_fraction_basis"] == "INITIAL_CASH"
    assert result["execution_authority"] is False
    encoded = json.dumps(result)
    assert "DO_NOT_FORWARD" not in encoded and "private.invalid" not in encoded


def test_home_configuration_context_rejects_wrong_account_digest_and_unconfigured_state():
    cases = (
        (_configured_inspection(), "paper-b", "c" * 64, "CONFIGURATION_ACCOUNT_MISMATCH"),
        (_configured_inspection(), "paper-a", "d" * 64, "CONFIGURATION_DIGEST_MISMATCH"),
        ({"status": "UNCONFIGURED", "configuration": None}, "paper-a", "c" * 64,
         "CONFIGURATION_NOT_CONFIGURED"),
    )
    for inspection, account, digest, reason in cases:
        result = build_home_configuration_context(
            configuration=inspection,
            account_id=account,
            configuration_digest=digest,
            strategy_version="strategy@2",
        )
        assert result["status"] == "UNKNOWN"
        assert result["account_id"] is None and result["configuration_digest"] is None
        assert result["initial_cash"] is None and result["max_position_lots"] is None
        assert reason in result["missing_fields"]


def test_home_configuration_context_keeps_invalid_or_absent_values_unknown():
    body = _configured_inspection()["configuration"]
    body.pop("max_position_lots")
    body["max_cash_fraction"] = "NaN"
    body["initial_cash"] = "0"
    result = build_home_configuration_context(
        configuration={"status": "CONFIGURED", "configuration": body},
        account_id="paper-a",
        configuration_digest="c" * 64,
        strategy_version="strategy@2",
    )
    assert result["status"] == "CONFIGURED"
    assert result["initial_cash"] is None
    assert result["max_position_lots"] is None
    assert result["max_cash_fraction"] is None
    assert {
        "INITIAL_CASH_UNKNOWN", "MAX_POSITION_LOTS_UNKNOWN", "MAX_CASH_FRACTION_UNKNOWN",
    } <= set(result["missing_fields"])


class _PromptCaptureModel:
    def __init__(self):
        self.calls = []

    def complete(self, request_id, messages):
        self.calls.append((request_id, messages))
        return type("Completion", (), {
            "content": "收到。",
            "model": "controlled-test",
            "provider_id": "controlled-test",
            "evidence_origin": None,
        })()


def test_home_configuration_guidance_is_only_added_to_generic_home_chat(tmp_path):
    context_value = {
        "home_account_context": {"research_context": {"status": "NO_SAVED",
                                                         "current_strategy_match": None}},
        "home_account_configuration": {"scope": "ACCOUNT_CONFIGURED_ENVELOPE_ONLY"},
    }
    note = _home_generic_context_guidance(context_value, None)
    assert "NO_SAVED" in note and "current_strategy_match=null" in note
    assert "不得虚构未执行角色的观点" in note
    assert _home_generic_context_guidance(context_value, RISK_RESPONSE_CONTRACT) == ""
    assert _home_generic_context_guidance({"other_context": {}}, None) == ""

    with ProfileLease.acquire(tmp_path) as lease:
        store = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        model = _PromptCaptureModel()
        store.chat(
            command_key="home-context-guidance",
            channel="room",
            message="账户当前有哪些配置？",
            model_client=model,
            model_ready=True,
            model_name="controlled-test",
            model_reason=None,
            context=context_value,
        )
        prompt = model.calls[0][1][1]["content"]
        assert "不表示账户没有配置" in prompt
        assert "约300个中文字符" in prompt
