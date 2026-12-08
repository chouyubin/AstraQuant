from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import aq_next.paper_account_config as config
from aq_next.data.paper_phase_evidence import (
    PHASE_MANIFEST_SCHEMA,
    validate_phase_manifest_block,
)
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
    paper_default_policy_with_phase_execution,
)
from aq_next.paper_profile import policy_binding_digest
from aq_next.persistence.ledger import (
    ClockReading,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PaperLedgerStore,
)
from aq_next.research.team_binding import MODEL_ROLE_IDS, ROLE_SPEC_VERSION


ACCOUNT_ID = "PAPER-CONFIG6-CONTROLLED-ACCOUNT"
SOURCE_ID = "minute.v7.contract"
TRADING_DAYS = ["2026-10-05", "2026-10-06"]
TZ = timezone(timedelta(hours=8))
_NO_SELECTED_CLOSEOUT = object()


def _phase_manifest(participation_rate: str = "0.10") -> dict:
    specs = [
        ("OPEN_AUCTION", "LIMIT", "DISCRETE_09:25", "AQN-PAPER-PHASE-EVIDENCE/1", "AQN-PAPER-PHASE-EVIDENCE/1", "OPEN_AUCTION_MATCH", "AUCTION_TOTAL_SHARE", "PAPER_PHASE_POOL@1", ["phase.provider.contract"]),
        ("CONTINUOUS", "LIMIT", "VERIFIED_60S_INTERVAL", "AQN-PAPER-MINUTE-BAR-SHARE/1", "AQN-PAPER-MINUTE-BAR-SHARE/1", "RAW_BAR_CLOSE", "NONOVERLAP_60S_SHARE", "PAPER_MINUTE_PARTICIPATION@1", [SOURCE_ID]),
        ("CLOSE_AUCTION", "LIMIT", "DISCRETE_15:00", "AQN-PAPER-PHASE-EVIDENCE/1", "AQN-PAPER-PHASE-EVIDENCE/1", "CLOSE_AUCTION_MATCH", "AUCTION_TOTAL_SHARE", "PAPER_PHASE_POOL@1", ["phase.provider.contract"]),
        ("FIXED_PRICE_ACCEPTANCE", "CLOSING_PRICE", "SUBMISSION_ONLY", "AQN-PAPER-MARKET-CONTEXT/1", "AQN-PAPER-MARKET-CONTEXT/1", "NONE", "NONE", "NONE", []),
        ("FIXED_PRICE_MATCH", "CLOSING_PRICE", "FIXED_PRICE_SESSION", "AQN-PAPER-PHASE-EVIDENCE/1", "AQN-PAPER-PHASE-EVIDENCE/1", "OFFICIAL_CLOSE", "FIXED_NONOVERLAP_INCREMENT_SHARE", "PAPER_PHASE_POOL@1", ["phase.provider.contract"]),
    ]
    phases = []
    for phase_id, order_kind, event_model, schema_id, evidence_id, price_kind, volume_scope, capacity_id, providers in specs:
        phases.append({
            "phase_id": phase_id,
            "order_kind": order_kind,
            "event_model": event_model,
            "evidence_schema_id": schema_id,
            "source_provider_contract_ids": providers,
            "source_evidence_contract_id": evidence_id,
            "price_kind": price_kind,
            "volume_scope": volume_scope,
            "capacity_policy_id": capacity_id,
        })
    return {
        "schema_id": PHASE_MANIFEST_SCHEMA,
        "exchange_rule_version": "CN-A-SHARE-2026-07-06",
        "market_context_source_provider_contract_ids": ["context.provider.contract"],
        "phases": phases,
        "capacity": {
            "policy_id": "PAPER_PHASE_POOL@1",
            "participation_rate": participation_rate,
            "rounding": "FLOOR",
            "allocation_order_id": "SAME_LEDGER_ACCEPT_SEQUENCE_THEN_LIMIT_CROSSING",
            "physical_identity_policy_id": "PAPER-PHYSICAL-PHASE-INTERVAL@1",
            "exchange_queue_priority_claim": "NONE",
        },
        "commit_leeway_seconds": 120,
    }


def _policy8(
    *, policy_id: str = "CONFIG6-PAPER-POLICY", participation_rate: str = "0.10",
    selected_closeout_policy_id: object = _NO_SELECTED_CLOSEOUT,
):
    policy7 = paper_default_policy_from_config(
        policy_id=policy_id,
        known_at=f"{TRADING_DAYS[0]}T00:00:00+08:00",
        instruments=("600000.SH",),
        lower="0.01",
        upper="100000.00",
        max_position_lots=2,
        max_cash_fraction="0.30",
        simulation_closeout_policy_id=(
            PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            if selected_closeout_policy_id is _NO_SELECTED_CLOSEOUT
            else selected_closeout_policy_id
        ),
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate=participation_rate,
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=(SOURCE_ID,),
    )
    phase = validate_phase_manifest_block(
        _phase_manifest(participation_rate),
        expected_minute_source_ids=(SOURCE_ID,),
        expected_minute_participation_rate=participation_rate,
    )
    return paper_default_policy_with_phase_execution(policy7, phase), phase


def _route(model: str = "controlled-model") -> dict:
    return {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "1" * 64,
        "endpoint_identity": "https://models.example.invalid/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "CONTROLLED_CONFIG6_KEY_REF",
        "requested_model_id": model,
        "request_options": {},
        "capacity": {
            "context_tokens": 4096,
            "output_tokens": 128,
            "max_input_bytes": 8192,
            "max_response_bytes": 4096,
            "capacity_basis": {
                "kind": "CONSERVATIVE_UNKNOWN",
                "source_ref": "controlled-test-only",
                "observed_at": "2026-10-04T00:00:00+00:00",
            },
            "token_count_method": {
                "method_id": "controlled-unknown",
                "source_ref": "controlled-test-only",
            },
        },
        "timeout_seconds": 5,
        "concurrency_limit": 1,
    }


def _routes() -> list[dict]:
    return [{"role_id": role, "primary": _route(), "fallbacks": []} for role in MODEL_ROLE_IDS]


def _minimal6(*, account_id: str = ACCOUNT_ID, participation_rate: str = "0.10") -> dict:
    policy, phase = _policy8(participation_rate=participation_rate)
    manifest = policy.manifest()
    return {
        "symbols": ["600000.SH"],
        "strategy_version": "paper-default@1",
        "model_name": "controlled-model",
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "trading_days": list(TRADING_DAYS),
        "data_binding_id": "LOCAL_REPLAY",
        "clock_binding_id": "system-clock",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "minute_bar_source_provider_contract_ids": [SOURCE_ID],
        "team_role_routes": _routes(),
        "max_position_lots": 2,
        "max_cash_fraction": "0.30",
        "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "execution_bundle": {
            "schema": config.EXECUTION_BUNDLE_SCHEMA_V2,
            "policy_manifest": manifest,
        },
        "phase_execution_binding": {
            "schema": config.PHASE_CONSUMER_BINDING_SCHEMA,
            "consumer_contract_id": "AQN-PAPER-PHASE-CONTINUOUS-CONSUMER/1",
            "phase_evidence_contract_id": "AQN-PAPER-PHASE-EVIDENCE/1",
            "phase_id": "CONTINUOUS",
            "execution_policy_digest": policy_binding_digest(manifest),
            "phase_manifest_digest": phase.manifest_digest,
        },
    }


def _minimal6_with_selected_closeout(selected_closeout_policy_id: str | None) -> dict:
    minimal = _minimal6()
    policy, phase = _policy8(
        selected_closeout_policy_id=selected_closeout_policy_id,
    )
    manifest = policy.manifest()
    minimal["simulation_closeout_policy_id"] = selected_closeout_policy_id
    minimal["execution_bundle"] = {
        "schema": config.EXECUTION_BUNDLE_SCHEMA_V2,
        "policy_manifest": manifest,
    }
    minimal["phase_execution_binding"] = {
        "schema": config.PHASE_CONSUMER_BINDING_SCHEMA,
        "consumer_contract_id": "AQN-PAPER-PHASE-CONTINUOUS-CONSUMER/1",
        "phase_evidence_contract_id": "AQN-PAPER-PHASE-EVIDENCE/1",
        "phase_id": "CONTINUOUS",
        "execution_policy_digest": policy_binding_digest(manifest),
        "phase_manifest_digest": phase.manifest_digest,
    }
    return minimal


def _derive6(*, account_id: str = ACCOUNT_ID, initial_cash: str = "100000.00", **kwargs) -> dict:
    return config.derive_account_request(
        _minimal6(account_id=account_id, **kwargs),
        account_id=account_id,
        initial_cash=initial_cash,
    )


def _body6(request: dict, *, command_key: str = "config6-save", account_id: str = ACCOUNT_ID, initial_cash: str = "100000.00") -> dict:
    normalized = config._normalize_request(
        request, account_id=account_id, initial_cash=initial_cash
    )
    return config._build_body(
        command_key=command_key,
        request={**normalized, "account_id": account_id, "initial_cash": initial_cash},
    )


def _canonical_json(value: object) -> str:
    return config._canonical(value)


def _ledger_state_for(manifest: dict, calendar_id: str, days: list[str], *, version: int = 1) -> dict:
    return {
        "version": version,
        "orders": [],
        "lots": [],
        "policy_bindings": {manifest["policy_id"]: _canonical_json(manifest)},
        "calendar_bindings": {calendar_id: list(days)},
    }


class _ControlledClock:
    def __call__(self):
        point = datetime(2026, 10, 5, 9, 0, tzinfo=TZ)
        return ClockReading(point, point, "CONTROLLED_CONFIG6_STATIC_TEST")


def test_config6_full_v8_round_trip_and_projection_are_static():
    request = _derive6()
    _, phase = _policy8()
    body = _body6(request)
    raw = (_canonical_json(body) + "\n").encode("utf-8")
    parsed = config._parse_body(raw)
    assert parsed == body
    assert parsed["schema"] == config.SCHEMA_V6
    assert parsed["execution_bundle"]["schema"] == config.EXECUTION_BUNDLE_SCHEMA_V2
    assert parsed["execution_bundle"]["policy_manifest"]["implementation"] == "paper-default-policy/8"
    assert parsed["phase_execution_binding"]["execution_policy_digest"] == parsed["policy_digest"]
    assert parsed["phase_execution_binding"]["phase_manifest_digest"] == phase.manifest_digest
    assert config.validate_execution_bundle_v2(
        parsed["execution_bundle"],
        policy_id=parsed["policy_id"],
        policy_digest=parsed["policy_digest"],
        symbols=parsed["symbols"],
        schedule=parsed["schedule"],
        selected_source_ids=parsed["minute_bar_source_provider_contract_ids"],
        risk={"max_position_lots": parsed["max_position_lots"], "max_cash_fraction": parsed["max_cash_fraction"]},
        simulation_closeout_policy_id=parsed["simulation_closeout_policy_id"],
    )["policy_manifest"] == parsed["execution_bundle"]["policy_manifest"]
    assert policy_binding_digest(parsed["execution_bundle"]["policy_manifest"]) == parsed["policy_digest"]


@pytest.mark.parametrize(
    "selected_closeout_policy_id",
    (PAPER_SIMULATED_COMMIT_DEADLINE, None),
)
def test_config6_composed_closeout_selection_is_distinct_from_partial_deadline(
    selected_closeout_policy_id,
):
    request = config.derive_account_request(
        _minimal6_with_selected_closeout(selected_closeout_policy_id),
        account_id=ACCOUNT_ID,
        initial_cash="100000.00",
    )
    body = _body6(request)
    manifest = body["execution_bundle"]["policy_manifest"]
    assert "selected_closeout_policy_id" in manifest
    assert manifest["selected_closeout_policy_id"] == selected_closeout_policy_id
    assert manifest["simulation_closeout"]["policy_id"] == (
        PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
    )
    assert body["simulation_closeout_policy_id"] == selected_closeout_policy_id

    validated = config.validate_execution_bundle_v2(
        body["execution_bundle"],
        policy_id=body["policy_id"],
        policy_digest=body["policy_digest"],
        symbols=body["symbols"],
        schedule=body["schedule"],
        selected_source_ids=body["minute_bar_source_provider_contract_ids"],
        risk={
            "max_position_lots": body["max_position_lots"],
            "max_cash_fraction": body["max_cash_fraction"],
        },
        simulation_closeout_policy_id=selected_closeout_policy_id,
    )
    assert validated["policy_manifest"] == manifest

    with pytest.raises(config.PaperAccountConfigError) as missing_choice:
        config.validate_execution_bundle_v2(
            body["execution_bundle"],
            policy_id=body["policy_id"],
            policy_digest=body["policy_digest"],
            symbols=body["symbols"],
            schedule=body["schedule"],
            selected_source_ids=body["minute_bar_source_provider_contract_ids"],
            risk={
                "max_position_lots": body["max_position_lots"],
                "max_cash_fraction": body["max_cash_fraction"],
            },
        )
    assert missing_choice.value.code == "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"

    conflicting_choice = (
        None if selected_closeout_policy_id == PAPER_SIMULATED_COMMIT_DEADLINE
        else PAPER_SIMULATED_COMMIT_DEADLINE
    )
    with pytest.raises(config.PaperAccountConfigError) as conflict:
        config._normalize_request(
            {**request, "simulation_closeout_policy_id": conflicting_choice},
            account_id=ACCOUNT_ID,
            initial_cash="100000.00",
        )
    assert conflict.value.code == "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"


def test_config6_explicit_null_requires_composition_and_legacy_omission_stays_compatible():
    legacy = _minimal6()
    legacy.pop("simulation_closeout_policy_id")
    derived = config.derive_account_request(
        legacy, account_id=ACCOUNT_ID, initial_cash="100000.00",
    )
    assert "simulation_closeout_policy_id" not in derived
    assert config._normalize_request(
        derived, account_id=ACCOUNT_ID, initial_cash="100000.00",
    )["execution_bundle"]["policy_manifest"] == derived["execution_bundle"]["policy_manifest"]

    explicit_null = _minimal6()
    explicit_null["simulation_closeout_policy_id"] = None
    with pytest.raises(config.PaperAccountConfigError) as invalid_null:
        config.derive_account_request(
            explicit_null, account_id=ACCOUNT_ID, initial_cash="100000.00",
        )
    assert invalid_null.value.code == "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"

    composed = _minimal6_with_selected_closeout(None)
    composed_request = config.derive_account_request(
        composed, account_id=ACCOUNT_ID, initial_cash="100000.00",
    )
    composed_request.pop("simulation_closeout_policy_id")
    with pytest.raises(config.PaperAccountConfigError) as omitted_null:
        config._normalize_request(
            composed_request, account_id=ACCOUNT_ID, initial_cash="100000.00",
        )
    assert omitted_null.value.code == "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"


@pytest.mark.parametrize("tamper", ["phase_digest", "phase_id", "wrapper", "manifest_projection"])
def test_config6_rehashed_phase_or_bundle_tamper_is_rejected_before_factory_router(
    tmp_path, monkeypatch, tamper, isolated_profile_lease_factory,
):
    from aq_next.research import team_factory as factory_module
    from aq_next.research.team_router import TrustedCapacityRegistry
    from aq_next.research.team_records import TeamRecordStore

    body = _body6(_derive6())
    if tamper == "phase_digest":
        body["phase_execution_binding"]["phase_manifest_digest"] = "f" * 64
    elif tamper == "phase_id":
        body["phase_execution_binding"]["phase_id"] = "OPEN_AUCTION"
    elif tamper == "wrapper":
        body["execution_bundle"]["schema"] = config.EXECUTION_BUNDLE_SCHEMA
    else:
        body["execution_bundle"]["policy_manifest"]["phase_execution"]["phases"][1]["source_provider_contract_ids"] = ["minute.other.contract"]
    body["digest"] = config._body_digest(body)

    calls = []

    class _Router:
        def __init__(self, **_kwargs):
            calls.append("router")

    monkeypatch.setattr(factory_module, "TrustedTeamRoleRouter", _Router)
    profile = tmp_path / f"factory-{tamper}"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    with pytest.raises(factory_module.PaperTeamFactoryError) as rejected:
        factory_module.PaperTeamRunnerFactory(
            profile_dir=profile,
            configuration=body,
            record_store=TeamRecordStore(profile, profile_lease=lease),
            route_clients={},
            capacity_registry=TrustedCapacityRegistry(),
            clock=lambda: None,
            clock_ready=lambda: True,
        )
    assert rejected.value.args == ("TEAM_FACTORY_CONFIGURATION_INVALID",)
    assert calls == []


@pytest.mark.parametrize("binding_kind", ["fresh", "exact_v8", "bound_v7", "different_v8", "evolved_unbound"])
def test_config6_ledger_binding_accepts_only_fresh_or_exact_v8(
    tmp_path, monkeypatch, binding_kind, isolated_profile_lease_factory,
):
    import aq_next.persistence.ledger as ledger_module

    request = _derive6()
    policy8 = request["execution_bundle"]["policy_manifest"]
    if binding_kind == "fresh":
        state = {"version": 0, "orders": [], "lots": [], "policy_bindings": {}, "calendar_bindings": {}}
    elif binding_kind == "exact_v8":
        state = _ledger_state_for(policy8, request["calendar_id"], request["schedule"]["trading_days"])
    elif binding_kind == "bound_v7":
        policy7 = copy.deepcopy(policy8)
        policy7["implementation"] = "paper-default-policy/7"
        policy7.pop("phase_execution")
        state = _ledger_state_for(policy7, request["calendar_id"], request["schedule"]["trading_days"])
    elif binding_kind == "different_v8":
        different = _policy8(participation_rate="0.20")[0].manifest()
        state = _ledger_state_for(different, request["calendar_id"], request["schedule"]["trading_days"])
    else:
        state = {"version": 1, "orders": [], "lots": [], "policy_bindings": {}, "calendar_bindings": {}}

    profile = tmp_path / binding_kind
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    ledger_path = profile / "paper.sqlite3"
    # Keep the fixture a real owned SQLite database; the snapshot is controlled
    # so each binding shape is isolated from unrelated Ledger command setup.
    fixture_store = PaperLedgerStore(
        ledger_path, policies={}, calendars={}, profile_lease=lease
    )
    fixture_store.initialize(ACCOUNT_ID, "100000.00", origin="PAPER_DEFAULT")
    monkeypatch.setattr(ledger_module.PaperLedgerStore, "snapshot", lambda _self: copy.deepcopy(state))
    if binding_kind in {"fresh", "exact_v8"}:
        config._validate_config6_ledger_binding(profile, request, profile_lease=lease)
    else:
        with pytest.raises(config.PaperAccountConfigError) as rejected:
            config._validate_config6_ledger_binding(profile, request, profile_lease=lease)
        assert rejected.value.code == "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID"


@pytest.mark.parametrize("binding_kind", ["bound_v7", "different_v8", "evolved_unbound"])
def test_config6_save_rejects_nonmatching_or_evolved_ledger_without_mutation(
    tmp_path, monkeypatch, binding_kind, isolated_profile_lease_factory,
):
    import aq_next.persistence.ledger as ledger_module

    request = _derive6()
    manifest = request["execution_bundle"]["policy_manifest"]
    if binding_kind == "bound_v7":
        other = copy.deepcopy(manifest)
        other["implementation"] = "paper-default-policy/7"
        other.pop("phase_execution")
        state = _ledger_state_for(other, request["calendar_id"], request["schedule"]["trading_days"])
    elif binding_kind == "different_v8":
        other = _policy8(participation_rate="0.20")[0].manifest()
        state = _ledger_state_for(other, request["calendar_id"], request["schedule"]["trading_days"])
    else:
        state = {"version": 1, "orders": [], "lots": [], "policy_bindings": {}, "calendar_bindings": {}}

    profile = tmp_path / f"save-{binding_kind}"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    ledger_path = profile / "paper.sqlite3"
    original_ledger = b"initialized-controlled-ledger"
    ledger_path.write_bytes(original_ledger)
    monkeypatch.setattr(
        config,
        "inspect_initialized_account",
        lambda _profile: {"account": {"account_id": ACCOUNT_ID, "initial_cash": "100000.00", "account_type": "PAPER_CASH"}},
    )
    monkeypatch.setattr(config, "validate_config4_current_bindings", lambda *_a, **_k: None)
    monkeypatch.setattr(ledger_module.PaperLedgerStore, "snapshot", lambda _self: copy.deepcopy(state))
    with pytest.raises(config.PaperAccountConfigError) as rejected:
        config.save_account_configuration(
            profile,
            profile_lease=lease,
            command_key="config6-must-not-write",
            configuration=request,
        )
    assert rejected.value.code == "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID"
    assert ledger_path.read_bytes() == original_ledger
    assert not (profile / config.FILE_NAME).exists()


def test_config6_unbound_save_assembly_exact_v8_repair_and_reassembly_preserve_manifest(
    tmp_path, monkeypatch,
):
    from aq_next.data import paper_market_data as market_data
    from aq_next.paper_account_assembly import (
        assemble_account_siblings,
        inspect_assembled_runtime_gaps,
        reassemble_account_siblings,
    )
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    monkeypatch.setattr(config, "validate_config4_current_bindings", lambda *_a, **_k: None)
    profile = tmp_path / "config6-lifecycle"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        initialized = workbench.execute(
            "initialize_account",
            {"command_key": "config6-lifecycle-init", "initial_cash": "100000.00"},
        )
        account_id = initialized["account_id"]
        initial_cash = initialized["initial_cash"]
        request = _derive6(account_id=account_id, initial_cash=initial_cash)
        original_ledger = (profile / "paper.sqlite3").read_bytes()
        saved = config.save_account_configuration(
            profile,
            profile_lease=lease,
            command_key="config6-lifecycle-save",
            configuration=request,
        )
        assert saved["schema"] == config.SCHEMA_V6
        assert saved["execution_bundle"]["policy_manifest"]["implementation"] == "paper-default-policy/8"
        assert saved["phase_execution_binding"]["execution_policy_digest"] == saved["policy_digest"]
        assert (profile / "paper.sqlite3").read_bytes() == original_ledger

        first_receipt = assemble_account_siblings(
            profile, lease, command_key="config6-lifecycle-assemble"
        )
        assert first_receipt["configuration_digest"] == saved["digest"]
        assert (profile / "paper.sqlite3").read_bytes() == original_ledger

        policy = paper_default_policy_from_manifest(saved["execution_bundle"]["policy_manifest"])
        store = PaperLedgerStore(
            profile / "paper.sqlite3",
            policies={policy.policy_id: policy},
            calendars={saved["calendar_id"]: tuple(saved["schedule"]["trading_days"])},
            clock=_ControlledClock(),
            profile_lease=lease,
        )
        bound = store.bind_execution_policy(
            "config6-controlled-ledger-bind-v8",
            store.snapshot()["version"],
            policy=policy,
            calendar_id=saved["calendar_id"],
            calendar_days=tuple(saved["schedule"]["trading_days"]),
        )
        assert bound["status"] == "BOUND"
        expected_manifest = saved["execution_bundle"]["policy_manifest"]

        monkeypatch.setattr(
            market_data,
            "registered_minute_bar_source_provider_contract_ids",
            lambda: (_ for _ in ()).throw(AssertionError("CONFIG/6 repair must not read today's source registry")),
        )
        repaired = config.repair_configuration_from_ledger(
            profile,
            profile_lease=lease,
            command_key="config6-lifecycle-repair",
        )
        restored = config.inspect_account_configuration(profile)["configuration"]
        assert repaired["schema"] == config.SCHEMA_V6
        assert restored["schema"] == config.SCHEMA_V6
        assert restored["execution_bundle"]["policy_manifest"] == expected_manifest
        assert restored["phase_execution_binding"] == saved["phase_execution_binding"]
        assert restored["digest"] != first_receipt["configuration_digest"]

        rebuilt = reassemble_account_siblings(
            profile, lease, command_key="config6-lifecycle-reassemble"
        )
        assert rebuilt["configuration_digest"] == restored["digest"]
        state = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease
        ).snapshot()
        assert state["policy_bindings"][policy.policy_id] == _canonical_json(expected_manifest)
        assert state["calendar_bindings"][restored["calendar_id"]] == restored["schedule"]["trading_days"]
        assert "PAPER_DEFAULT_POLICY_INVALID" not in inspect_assembled_runtime_gaps(profile)["gaps"]

        ledger_after_rebuild = (profile / "paper.sqlite3").read_bytes()
        replayed = reassemble_account_siblings(
            profile, lease, command_key="config6-lifecycle-reassemble"
        )
        assert replayed == rebuilt
        assert (profile / "paper.sqlite3").read_bytes() == ledger_after_rebuild
    finally:
        bootstrap.close()
        lease.close()


def test_config6_team_factory_rejects_tampered_body_and_accepts_full_static_binding(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    import aq_next.research.team_factory as factory_module
    from aq_next.providers.budgeted import BudgetKind
    from aq_next.research.decision_pipeline import ResearchTask
    from aq_next.research.team_router import TrustedCapacityRegistry
    from aq_next.research.team_records import TeamRecordStore

    body = _body6(_derive6())
    profile = tmp_path / "factory-config6-profile"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    store = TeamRecordStore(profile, profile_lease=lease)
    now = datetime(2026, 10, 5, 9, 0, tzinfo=TZ)
    captured = {}

    class _Router:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    class _Runner:
        def __init__(self, **kwargs):
            captured["runner_kwargs"] = kwargs

    monkeypatch.setattr(factory_module, "TrustedTeamRoleRouter", _Router)
    monkeypatch.setattr(factory_module, "ResearchTeamRunner", _Runner)
    factory = factory_module.PaperTeamRunnerFactory(
        profile_dir=profile,
        configuration=body,
        record_store=store,
        route_clients={},
        capacity_registry=TrustedCapacityRegistry(),
        clock=lambda: ClockReading(now, now, "CONTROLLED_CONFIG6_FACTORY_TEST"),
        clock_ready=lambda: True,
    )
    task = ResearchTask(
        task_id="config6-factory-task",
        snapshot_id="snapshot-config6",
        strategy_version="paper-default@1",
        instrument_ids=("600000.SH",),
        evidence_refs=(),
        created_at=now.isoformat(),
        expires_at=(now + timedelta(minutes=20)).isoformat(),
        data_origin="CONTROLLED_SOURCE_FIXTURE",
        decision_schema_version=2,
    )
    context = factory.prepare(
        task,
        {"snapshot_hash": "a" * 64, "fixture": "controlled"},
        (),
        trusted_runtime_identity={
            "account_id": body["account_id"],
            "profile_id": "paper-profile:controlled",
            "account_profile_binding_id": "paper-account-profile:controlled",
        },
        model_grant_identity=(
            body["model_grant_id"],
            body["model_grant_version"],
            body["model_account_id"],
            BudgetKind.MODEL,
        ),
    )
    assert context.record_store is store
    assert captured["record_store"] is store
    assert captured["binding"]["preset_digest"] == body["digest"]
    assert captured["binding"]["usage_grant"]["account_id"] == body["account_id"]
    assert captured["runner_kwargs"]["record_store"] is store
    assert [row["role_id"] for row in captured["binding"]["roles"]] == list(MODEL_ROLE_IDS)
    assert captured["binding"]["roles"][0]["primary"] == body["team_role_routes"][0]["primary"]


def test_config6_normal_bootstrap_wires_saved_connection_to_original_budget_owner_without_provider_call(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    """Normal CONFIG/6 startup uses the saved grant through its exact Budget owner."""
    import aq_next.providers.budgeted as budgeted
    from aq_next.data import paper_market_data
    import aq_next.paper_runtime_resources as runtime_resources
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )

    profile = tmp_path / "config6-normal-bootstrap"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    model_calls = []

    def forbidden_opener(*_args, **_kwargs):
        model_calls.append("provider")
        raise AssertionError("CONFIG/6 open and blocked Start must not call the provider")

    monkeypatch.setattr(budgeted, "_default_opener", forbidden_opener)
    monkeypatch.setattr(
        paper_market_data,
        "registered_minute_bar_source_provider_contract_ids",
        lambda: (SOURCE_ID,),
    )
    try:
        saved_model = workbench.execute("save_model_settings", {
            "command_key": "config6-normal-model-settings",
            "config": {
                "provider_type": "openai-compatible",
                "display_name": "Isolated CONFIG6 Bootstrap fixture",
                "deep_model": "mimo-v2.6-flash",
                "quick_model": "mimo-v2.6-pro",
                "base_url": "https://api.xiaomimimo.com/v1",
                "protocol": "openai-chat-completions",
                "deployment": "USER_CONFIGURED_REMOTE",
                "api_key_ref": "CONTROLLED_CONFIG6_BOOTSTRAP_KEY_REF",
                "timeout": 5.0,
                "max_retries": 0,
                "max_output_tokens": 128,
                "max_input_bytes": 200_000,
                "enabled": True,
                # Temporary TEST profile only. The value is never returned or
                # written into an evidence record.
                "api_key": "controlled-test-only-secret",
            },
        })
        assert saved_model["status"] == "SAVED"
        assert saved_model["config"]["api_key_set"] is True
        assert "api_key" not in saved_model["config"]

        workbench.execute("initialize_account", {
            "command_key": "config6-normal-account-init",
            "initial_cash": "100000.00",
        })
        minimal = _minimal6()
        minimal["model_name"] = "mimo-v2.6-pro"
        derived = workbench.execute("derive_account_configuration", {
            "minimal": minimal,
        })["configuration"]
        assert derived["model_name"] == "mimo-v2.6-pro"
        assert len(derived["team_role_routes"]) == len(MODEL_ROLE_IDS)
        assert [row["role_id"] for row in derived["team_role_routes"]] == list(MODEL_ROLE_IDS)
        assert all(
            row["primary"]["endpoint_identity"] == "https://api.xiaomimimo.com/v1"
            and row["primary"]["credential_ref"] == "CONTROLLED_CONFIG6_BOOTSTRAP_KEY_REF"
            for row in derived["team_role_routes"]
        )

        saved = workbench.execute("configure_account", {
            "command_key": "config6-normal-account-save",
            "configuration": derived,
        })
        assembly = workbench.execute("assemble_account", {
            "command_key": "config6-normal-account-assemble",
        })
        assert saved["schema"] == config.SCHEMA_V6
        assert assembly["configuration_digest"] == saved["digest"]

        # This legacy CONFIG/6 fixture takes Bootstrap.configure_account's
        # research-team-routes branch, which calls the original BudgetStore's
        # ensure_model_usage_grant after the account save. Confirm that grant
        # through the existing read-only resource verifier before opening.
        assert derived["research_team_role_spec_version"] == "research-team-roles@2"
        assert runtime_resources._read_only_config4_model_grant(
            profile, saved, profile_lease=lease, config6_static=True,
        ) == "ACTIVE"

        budget_path = profile / "model-budget.sqlite3"
        before_budget = budget_path.read_bytes() if budget_path.exists() else None
        budget_sidecars = tuple(
            Path(str(budget_path) + suffix)
            for suffix in ("-journal", "-wal", "-shm")
        )
        before_sidecars = tuple(path.exists() for path in budget_sidecars)
        opened = workbench.execute("open_paper_application", {
            "command_key": "config6-normal-paper-open",
        })
        resources = bootstrap._paper_resources
        assert opened["host_origin"] == "OPENED_NOW"
        assert opened["status"] == "NOT_READY"
        assert bootstrap.paper_application is not None
        assert type(resources.budget_client).__name__ == "BudgetedModelClient"
        original_budget_owner = resources.budget_client.budget_store
        assert original_budget_owner._profile_lease is lease
        assert original_budget_owner._config6_owner is original_budget_owner
        assert lease._budget_store_owner_target(original_budget_owner) == budget_path
        assert resources.model_ready is False
        assert resources.research_team_readiness in {
            "PAPER_TEAM_MINUTE_SOURCE_NOT_READY",
            "PAPER_TEAM_CAPACITY_NOT_QUALIFIED",
        }
        assert (budget_path.read_bytes() if budget_path.exists() else None) == before_budget
        assert tuple(path.exists() for path in budget_sidecars) == before_sidecars
        assert model_calls == []
    finally:
        bootstrap.close()
        lease.close()
