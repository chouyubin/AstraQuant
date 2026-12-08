from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import sys
import uuid
from pathlib import Path

import pytest

from aq_next.execution import paper_default_policy as canonical_policy
from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
    policy_binding_digest,
)


ACCOUNT_ID = "paper-account-0123456789"


def _seed(*, closeout_choice: str = "AFTER_WINDOW_PLUS_2_MINUTES") -> dict[str, object]:
    grant_id = "paper-model-grant-" + hashlib.sha256(
        ACCOUNT_ID.encode("utf-8")
    ).hexdigest()[:24]
    return {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        "account_id": ACCOUNT_ID,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": "a" * 64,
        "profile_lease_instance_nonce": "b" * 64,
        "profile_lease_lifecycle_generation": 3,
        "canonical_choices": {
            "model_name": "mimo-v2.6-pro",
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": closeout_choice,
        },
        "public_model_route_projection_digest": "c" * 64,
        "public_model_route_generation": 4,
        "server_defaults": {
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "strategy_version": "paper-default@1",
            "schedule_id": "paper-default-schedule",
            "schedule_version": 2,
            "calendar_id": "CN-TRADE-DAYS-2026",
            "calendar_digest": "d" * 64,
            "trading_days": ["2026-10-14", "2026-10-15"],
            "trusted_clock_display_name": "可信系统时钟",
        },
        "planned_grant_identity": {
            "account_id": ACCOUNT_ID,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": ACCOUNT_ID,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


def _load_owner_module():
    module_name = f"_config6_policy_admission_{uuid.uuid4().hex}"
    source = Path(canonical_policy.__file__).resolve()
    spec = importlib.util.spec_from_file_location(module_name, source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module_name, module


@pytest.fixture
def policy_module():
    module_name, module = _load_owner_module()
    try:
        yield module
    finally:
        sys.modules.pop(module_name, None)


def _candidate(*, closeout_choice: str = "AFTER_WINDOW_PLUS_2_MINUTES"):
    return build_config6_prospective_candidate_v2(
        seed_payload=_seed(closeout_choice=closeout_choice)
    )


def test_policy_admission_projects_current_builder_inputs_without_building_runtime(
    policy_module, monkeypatch,
):
    candidate = _candidate()
    subject = build_config6_prospective_subject(candidate)

    def forbidden_builder(**kwargs):
        pytest.fail("candidate admission must not build an account policy")

    monkeypatch.setattr(policy_module, "paper_default_policy_from_config", forbidden_builder)
    admission = policy_module.admit_candidate(candidate, subject=subject)

    assert set(admission) == {
        "schema", "owner", "state", "prospective_candidate_digest",
        "owner_generation", "revocation_generation", "code", "source_projection",
    }
    assert admission["schema"] == "AQN-PAPER-CONFIG6-CANDIDATE-ADMISSION/1"
    assert admission["owner"] == "POLICY_SOURCE"
    assert admission["state"] == "ADMISSIBLE"
    assert admission["prospective_candidate_digest"] == candidate.prospective_candidate_digest
    assert admission["owner_generation"] == 1
    assert admission["revocation_generation"] == 0
    assert admission["code"] is None

    projection = admission["source_projection"]
    assert projection["schema"] == "AQN-PAPER-CONFIG6-POLICY-PROJECTION/1"
    assert projection["implementation"] == "paper-default-policy/8"
    assert projection["policy_source_digest"] == policy_module._CONFIG6_POLICY_OWNER_STATE.last_state_digest
    assert projection["fee_schedule_binding"] == policy_module.fee_schedule_binding()
    assert projection["lot_rule_binding"] == policy_module._config6_policy_lot_rule_binding()
    assert projection["closeout_composition"] == {
        "selected_closeout_policy_id": policy_module.PAPER_SIMULATED_COMMIT_DEADLINE,
        "execution_closeout_policy_id": (
            policy_module.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        ),
    }
    assert projection["builder_inputs"] == {
        "known_at": "2026-10-14T00:00:00+08:00",
        "lower": "0.01",
        "upper": "100000.00",
        "max_position_lots": 2,
        "max_cash_fraction": "0.20",
        "simulation_closeout_policy_id": policy_module.PAPER_SIMULATED_COMMIT_DEADLINE,
        "quantity_contract_id": policy_module.A_SHARE_QUANTITY_CONTRACT,
        "max_order_quantity": 400,
        "partial_fill_policy_id": policy_module.PAPER_PARTIAL_FILL,
        "capacity_policy_id": policy_module.PAPER_MINUTE_PARTICIPATION,
        "participation_rate": "0.10",
        "fee_policy_id": policy_module.ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        "minute_bar_source_provider_contract_ids": None,
    }


def test_window_evidence_choice_projects_partial_terms_and_distinct_selection(policy_module):
    candidate = _candidate(closeout_choice="WINDOW_EVIDENCE_ONLY")
    subject = build_config6_prospective_subject(candidate)

    admission = policy_module.admit_candidate(candidate, subject=subject)
    projection = admission["source_projection"]

    assert projection["implementation"] == "paper-default-policy/8"
    assert projection["closeout_composition"] == {
        "selected_closeout_policy_id": None,
        "execution_closeout_policy_id": (
            policy_module.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        ),
    }
    assert projection["builder_inputs"]["simulation_closeout_policy_id"] is None
    assert projection["builder_inputs"]["lower"] == "0.01"
    assert projection["builder_inputs"]["upper"] == "100000.00"
    assert projection["builder_inputs"]["quantity_contract_id"] == (
        policy_module.A_SHARE_QUANTITY_CONTRACT
    )
    assert projection["builder_inputs"]["partial_fill_policy_id"] == (
        policy_module.PAPER_PARTIAL_FILL
    )
    assert projection["builder_inputs"]["minute_bar_source_provider_contract_ids"] is None


def test_policy_admission_requires_exact_v2_candidate_and_issued_matching_subject(
    policy_module,
):
    candidate = _candidate()
    subject = build_config6_prospective_subject(candidate)

    copied_subject = copy.copy(subject)
    with pytest.raises(policy_module.LedgerError) as copied_error:
        policy_module.admit_candidate(candidate, subject=copied_subject)
    assert copied_error.value.code == "PAPER_DEFAULT_POLICY_SUBJECT_INVALID"

    other_candidate = _candidate(closeout_choice="WINDOW_EVIDENCE_ONLY")
    other_subject = build_config6_prospective_subject(other_candidate)
    with pytest.raises(policy_module.LedgerError) as mismatch_error:
        policy_module.admit_candidate(candidate, subject=other_subject)
    assert mismatch_error.value.code == "PAPER_DEFAULT_POLICY_SUBJECT_INVALID"

    candidate_v1_marker = {
        "schema": "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/1",
    }
    with pytest.raises(policy_module.LedgerError) as schema_error:
        policy_module.admit_candidate(candidate_v1_marker, subject=subject)
    assert schema_error.value.code == "PAPER_DEFAULT_POLICY_CANDIDATE_INVALID"


def _phase_block(policy_module, minute_ids: tuple[str, ...], rate: str):
    from aq_next.data.paper_phase_evidence import (
        EXCHANGE_RULE_VERSION,
        PHASE_MANIFEST_SCHEMA,
        _PHASE_ORDER,
        _PHASE_SPEC,
        validate_phase_manifest_block,
    )

    phase_provider_ids = ("controlled-phase-owner-v1",)
    phase_rows = []
    for phase_id in _PHASE_ORDER:
        spec = _PHASE_SPEC[phase_id]
        providers = (
            [] if phase_id == "FIXED_PRICE_ACCEPTANCE"
            else list(minute_ids) if phase_id == "CONTINUOUS"
            else list(phase_provider_ids)
        )
        volume_scope = spec["volume_scope"]
        if phase_id == "FIXED_PRICE_MATCH":
            volume_scope = "FIXED_NONOVERLAP_INCREMENT_SHARE"
        phase_rows.append({
            "phase_id": phase_id,
            "order_kind": spec["order_kind"],
            "event_model": spec["event_model"],
            "evidence_schema_id": spec["evidence_schema_id"],
            "source_provider_contract_ids": providers,
            "source_evidence_contract_id": spec["source_evidence_contract_id"],
            "price_kind": spec["price_kind"],
            "volume_scope": volume_scope,
            "capacity_policy_id": spec["capacity_policy_id"],
        })
    return validate_phase_manifest_block(
        {
            "schema_id": PHASE_MANIFEST_SCHEMA,
            "exchange_rule_version": EXCHANGE_RULE_VERSION,
            "market_context_source_provider_contract_ids": list(phase_provider_ids),
            "phases": phase_rows,
            "capacity": {
                "policy_id": "PAPER_PHASE_POOL@1",
                "participation_rate": rate,
                "rounding": "FLOOR",
                "allocation_order_id": "SAME_LEDGER_ACCEPT_SEQUENCE_THEN_LIMIT_CROSSING",
                "physical_identity_policy_id": "PAPER-PHYSICAL-PHASE-INTERVAL@1",
                "exchange_queue_priority_claim": "NONE",
            },
            "commit_leeway_seconds": 120,
        },
        expected_minute_source_ids=minute_ids,
        expected_minute_participation_rate=rate,
    )


def _build_phase_policy_manifest(
    policy_module, closeout_choice, selected_policy_id,
):
    candidate = _candidate(closeout_choice=closeout_choice)
    subject = build_config6_prospective_subject(candidate)
    admission = policy_module.admit_candidate(candidate, subject=subject)
    projection = admission["source_projection"]
    builder = projection["builder_inputs"]
    minute_ids = ("controlled-minute-owner-v1",)

    policy = policy_module.paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at=builder["known_at"],
        instruments=("600000.SH",),
        lower=builder["lower"],
        upper=builder["upper"],
        max_position_lots=builder["max_position_lots"],
        max_cash_fraction=builder["max_cash_fraction"],
        simulation_closeout_policy_id=builder["simulation_closeout_policy_id"],
        quantity_contract_id=builder["quantity_contract_id"],
        max_order_quantity=builder["max_order_quantity"],
        partial_fill_policy_id=builder["partial_fill_policy_id"],
        capacity_policy_id=builder["capacity_policy_id"],
        participation_rate=builder["participation_rate"],
        fee_policy_id=builder["fee_policy_id"],
        minute_bar_source_provider_contract_ids=minute_ids,
    )
    phase = _phase_block(policy_module, minute_ids, builder["participation_rate"])
    policy = policy_module.paper_default_policy_with_phase_execution(policy, phase)
    manifest = policy.manifest()

    assert manifest["implementation"] == "paper-default-policy/8"
    assert manifest["simulation_closeout"]["policy_id"] == (
        policy_module.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
    )
    assert manifest["selected_closeout_policy_id"] == selected_policy_id
    assert manifest["quantity_contract"]["max_order_quantity"] == 400
    assert manifest["partial_fill"]["participation_rate"] == "0.10"
    assert manifest["phase_execution"] == phase.as_dict()

    persisted_manifest = json.loads(json.dumps(manifest))
    rebuilt = policy_module.paper_default_policy_from_manifest(persisted_manifest)
    assert json.loads(json.dumps(rebuilt.manifest())) == persisted_manifest
    assert rebuilt.simulation_closeout_policy_id == (
        policy_module.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
    )
    assert rebuilt.selected_closeout_policy_id == selected_policy_id
    return manifest


@pytest.mark.parametrize(
    ("closeout_choice", "selected_policy_id"),
    [
        ("AFTER_WINDOW_PLUS_2_MINUTES", "PAPER_SIMULATED_COMMIT_DEADLINE@2"),
        ("WINDOW_EVIDENCE_ONLY", None),
    ],
)
def test_complete_owner_projection_builds_and_roundtrips_phase_policy(
    policy_module, closeout_choice, selected_policy_id,
):
    _build_phase_policy_manifest(policy_module, closeout_choice, selected_policy_id)


def test_closeout_choices_change_policy_binding_while_partial_contract_stays_fixed(
    policy_module,
):
    after_window = _build_phase_policy_manifest(
        policy_module, "AFTER_WINDOW_PLUS_2_MINUTES",
        "PAPER_SIMULATED_COMMIT_DEADLINE@2",
    )
    window_only = _build_phase_policy_manifest(
        policy_module, "WINDOW_EVIDENCE_ONLY", None,
    )

    assert after_window["simulation_closeout"] == window_only["simulation_closeout"]
    assert after_window["selected_closeout_policy_id"] != (
        window_only["selected_closeout_policy_id"]
    )
    assert policy_binding_digest(after_window) != policy_binding_digest(window_only)


def test_preexisting_partial_manifest_shape_remains_unchanged(policy_module):
    minute_ids = ("controlled-minute-owner-v1",)
    policy = policy_module.paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-10-14T00:00:00+08:00",
        instruments=("600000.SH",),
        max_position_lots=2,
        max_cash_fraction="0.20",
        simulation_closeout_policy_id=(
            policy_module.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        ),
        quantity_contract_id=policy_module.A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=policy_module.PAPER_PARTIAL_FILL,
        capacity_policy_id=policy_module.PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=policy_module.ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=minute_ids,
    )
    phase = _phase_block(policy_module, minute_ids, "0.10")
    manifest = policy_module.paper_default_policy_with_phase_execution(
        policy, phase,
    ).manifest()

    assert manifest["implementation"] == "paper-default-policy/8"
    assert "selected_closeout_policy_id" not in manifest
    persisted_manifest = json.loads(json.dumps(manifest))
    rebuilt = policy_module.paper_default_policy_from_manifest(persisted_manifest)
    assert json.loads(json.dumps(rebuilt.manifest())) == persisted_manifest
