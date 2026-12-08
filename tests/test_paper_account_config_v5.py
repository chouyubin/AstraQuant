from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import aq_next.paper_account_config as config
import aq_next.paper_runtime_resources as resources
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import (
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
)
from aq_next.research.team_binding import MODEL_ROLE_IDS, ROLE_SPEC_VERSION

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


_SOURCE_ID = "CONTROLLED_MINUTE_SOURCE@1"
_ACCOUNT_ID = "PAPER-ACCOUNT-TEST-05"
_TRADING_DAYS = ["2026-10-05", "2026-10-06"]


def _route(model: str = "quick-model") -> dict:
    return {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "1" * 64,
        "endpoint_identity": "https://models.example.invalid/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "CONTROLLED_KEY_REF",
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
    return [
        {"role_id": role, "primary": _route(), "fallbacks": []}
        for role in MODEL_ROLE_IDS
    ]


def _manifest(*, policy_id: str = "PAPER_DEFAULT_POLICY", symbols=None, days=None, sources=None):
    selected_symbols = tuple(symbols or ["600000.SH"])
    selected_days = list(days or _TRADING_DAYS)
    selected_sources = tuple(sources or [_SOURCE_ID])
    policy = paper_default_policy_from_config(
        policy_id=policy_id,
        known_at=f"{selected_days[0]}T00:00:00+08:00",
        instruments=selected_symbols,
        max_position_lots=2,
        max_cash_fraction="0.30",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=selected_sources,
    )
    return policy.manifest()


def _bundle(**kwargs) -> dict:
    return {
        "schema": config.EXECUTION_BUNDLE_SCHEMA,
        "policy_manifest": _manifest(**kwargs),
    }


def _minimal(*, bundle: dict | None = None, symbols=None, days=None, sources=None) -> dict:
    selected_symbols = list(symbols or ["600000.SH"])
    selected_days = list(days or _TRADING_DAYS)
    selected_sources = list(sources or [_SOURCE_ID])
    value = {
        "symbols": selected_symbols,
        "strategy_version": "paper-default@1",
        "model_name": "quick-model",
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "trading_days": selected_days,
        "data_binding_id": "LOCAL_REPLAY",
        "clock_binding_id": "system-clock",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "minute_bar_source_provider_contract_ids": selected_sources,
        "team_role_routes": _routes(),
        "max_position_lots": 2,
        "max_cash_fraction": "0.30",
        "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    }
    if bundle is not None:
        value["execution_bundle"] = bundle
    return value


def _derive5(*, bundle: dict | None = None, **kwargs) -> dict:
    return config.derive_account_request(
        _minimal(bundle=bundle or _bundle(), **kwargs),
        account_id=_ACCOUNT_ID,
        initial_cash="100000.00",
    )


def _body(request: dict, *, command_key: str = "cfg5-save") -> dict:
    normalized = config._normalize_request(
        request, account_id=_ACCOUNT_ID, initial_cash="100000.00"
    )
    return config._build_body(
        command_key=command_key,
        request={
            **normalized,
            "account_id": _ACCOUNT_ID,
            "initial_cash": "100000.00",
        },
    )


def test_config5_manifest_round_trip_and_legacy_body_golden_hashes():
    request5 = _derive5()
    body5 = _body(request5)
    parsed5 = config._parse_body((config._canonical(body5) + "\n").encode())
    assert body5["schema"] == config.SCHEMA_V5
    assert parsed5 == body5
    assert parsed5["execution_bundle"]["policy_manifest"]["implementation"] == "paper-default-policy/7"
    assert body5["policy_digest"] == config.policy_binding_digest(
        body5["execution_bundle"]["policy_manifest"]
    )

    # Frozen bytes from the immediately preceding CONFIG/3 and CONFIG/4 source.
    # The fixed input avoids date-dependent schedule output and proves the new
    # optional schema did not alter either legacy encoding.
    import importlib.util
    import inspect

    before_path = (
        Path(__file__).resolve().parent
        / "fixtures/config4_before_v5/paper_account_config.py"
    )
    assert hashlib.sha256(before_path.read_bytes()).hexdigest() == (
        "b9e3466b23ba6f93262a800f47422d7e2aaaba749e4de258c66a93f2f6ab6b6b"
    )
    spec = importlib.util.spec_from_file_location("aqn_config_v4_before_v5", before_path)
    assert spec is not None and spec.loader is not None
    before = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(before)

    def _preserves_listing_age(module) -> bool:
        """Whether *module* can reproduce a binding that predates the field.

        The listing-age risk term is optional and every legacy body omits it.
        New derivation materializes the approved 12-month default on purpose,
        so the only way to re-emit a legacy body byte for byte is the same
        ``_preserve_listing_age_policy`` switch the Ledger repair paths use.
        The frozen fixture predates the switch, so this is False for it.
        """
        parameters = inspect.signature(module.derive_account_request).parameters
        return "_preserve_listing_age_policy" in parameters

    def legacy_hash(module, config4: bool) -> str:
        minimal = _minimal()
        minimal.pop("max_position_lots")
        minimal.pop("max_cash_fraction")
        minimal.pop("simulation_closeout_policy_id")
        if not config4:
            for field in module._CONFIG_V4_FIELDS:
                minimal.pop(field)
        preserve = {}
        if _preserves_listing_age(module):
            preserve["_preserve_listing_age_policy"] = True
        derived = module.derive_account_request(
            minimal, account_id=_ACCOUNT_ID, initial_cash="100000.00", **preserve
        )
        normalized = module._normalize_request(
            derived, account_id=_ACCOUNT_ID, initial_cash="100000.00"
        )
        body = module._build_body(
            command_key="golden-config",
            request={
                **normalized,
                "account_id": _ACCOUNT_ID,
                "initial_cash": "100000.00",
            },
        )
        return hashlib.sha256((module._canonical(body) + "\n").encode()).hexdigest()

    assert legacy_hash(config, False) == legacy_hash(before, False)
    assert legacy_hash(config, True) == legacy_hash(before, True)
    assert legacy_hash(config, False) == "786fbec617985d45a7642796ff4b60b2f828ad079329a47b2afec377bf2bd8b0"
    assert legacy_hash(config, True) == "425715e9576cfd6722f893c3b2958ea66bae3745ecc73a2df43db5a62c748010"


@pytest.mark.parametrize(
    "changes",
    [
        {"symbols": ["600000.SH", "000001.SZ"]},
        {"days": ["2026-10-06", "2026-10-07"]},
        {"sources": ["OTHER_SOURCE@1"]},
    ],
)
def test_execution_bundle_rejects_policy_schedule_symbol_or_source_mismatch(monkeypatch, changes):
    import aq_next.data.paper_market_data as market_data

    monkeypatch.setattr(
        market_data,
        "registered_minute_bar_source_provider_contract_ids",
        lambda: (_ for _ in ()).throw(AssertionError("read-time registry lookup")),
    )
    minimal = _minimal(bundle=_bundle(), **changes)
    with pytest.raises(config.PaperAccountConfigError):
        config.derive_account_request(
            minimal, account_id=_ACCOUNT_ID, initial_cash="100000.00"
        )


def test_execution_bundle_rejects_conflicting_projection_and_unknown_keys():
    bad_projection = _derive5()
    bad_projection["max_position_lots"] = 3
    with pytest.raises(config.PaperAccountConfigError) as conflict:
        config._normalize_request(
            bad_projection, account_id=_ACCOUNT_ID, initial_cash="100000.00"
        )
    assert conflict.value.code == "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"

    unknown = _derive5()
    unknown["execution_bundle"]["unreviewed"] = True
    with pytest.raises(config.PaperAccountConfigError) as malformed:
        config._normalize_request(
            unknown, account_id=_ACCOUNT_ID, initial_cash="100000.00"
        )
    assert malformed.value.code == "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"

    missing_v4 = _derive5()
    missing_v4.pop("team_role_routes")
    with pytest.raises(config.PaperAccountConfigError) as incomplete:
        config._normalize_request(
            missing_v4, account_id=_ACCOUNT_ID, initial_cash="100000.00"
        )
    assert incomplete.value.code == "ACCOUNT_CONFIG_V4_FIELDS_INCOMPLETE"


def test_bundle_validator_returns_json_shape_and_does_not_use_today_registry(monkeypatch):
    import aq_next.data.paper_market_data as market_data

    monkeypatch.setattr(
        market_data,
        "registered_minute_bar_source_provider_contract_ids",
        lambda: (_ for _ in ()).throw(AssertionError("must remain pure")),
    )
    request = _derive5()
    validated = config.validate_execution_bundle(
        request["execution_bundle"],
        policy_id=request["policy_id"],
        policy_digest=request["policy_digest"],
        symbols=request["symbols"],
        schedule=request["schedule"],
        selected_source_ids=request["minute_bar_source_provider_contract_ids"],
        risk={"max_position_lots": 2, "max_cash_fraction": "0.30"},
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    )
    assert type(validated) is dict
    assert type(validated["policy_manifest"]["rules"]) is list
    assert validated["policy_manifest"]["implementation"] == "paper-default-policy/7"
    body = _body(request)
    reread = config._parse_body((config._canonical(body) + "\n").encode("utf-8"))
    assert reread["execution_bundle"] == body["execution_bundle"]


def test_ledger_repair_derivation_copies_only_bound_v7_and_verified_static_routes():
    request = _derive5()
    manifest = request["execution_bundle"]["policy_manifest"]
    static_team = {
        "research_team_role_spec_version": request["research_team_role_spec_version"],
        "minute_bar_source_provider_contract_ids": request[
            "minute_bar_source_provider_contract_ids"
        ],
        "team_role_routes": request["team_role_routes"],
        "execution_bundle": request["execution_bundle"],
    }
    repaired = config.derive_request_from_ledger_bindings(
        policy_manifest=manifest,
        calendar_id=request["calendar_id"],
        calendar_days=request["schedule"]["trading_days"],
        strategy_version=request["strategy_version"],
        model_name=request["model_name"],
        model_provider_id=request["model_provider_id"],
        schedule_overrides={
            field: request["schedule"][field]
            for field in config._DERIVATION_SCHEDULE_OVERRIDES
            if field in request["schedule"]
        },
        team_configuration=static_team,
        account_id=_ACCOUNT_ID,
    )
    assert repaired["execution_bundle"]["policy_manifest"] == manifest
    assert repaired["policy_digest"] == request["policy_digest"]
    assert repaired["team_role_routes"] == request["team_role_routes"]

    with pytest.raises(config.PaperAccountConfigError):
        config.derive_request_from_ledger_bindings(
            policy_manifest=manifest,
            calendar_id=request["calendar_id"],
            calendar_days=request["schedule"]["trading_days"],
            strategy_version=request["strategy_version"],
            model_name=request["model_name"],
            model_provider_id=request["model_provider_id"],
            team_configuration={"research_team_role_spec_version": ROLE_SPEC_VERSION},
            account_id=_ACCOUNT_ID,
        )


def test_actual_repair_reads_bound_v7_and_saved_config4_routes_without_live_registry(
    tmp_path, monkeypatch,
):
    import aq_next.data.paper_market_data as market_data
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
    from aq_next.persistence.profile_lease import ProfileLease

    monkeypatch.setattr(config, "validate_config4_current_bindings", lambda *_a, **_k: None)
    monkeypatch.setattr(
        market_data,
        "registered_minute_bar_source_provider_contract_ids",
        lambda: (_ for _ in ()).throw(AssertionError("repair must not read today's registry")),
    )
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = _lease_support.at(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    from test_paper_account_config_v4 import _controlled_model_binding

    _controlled_model_binding(profile, profile_lease=lease)

    class _Clock:
        def __call__(self):
            point = datetime(2026, 10, 4, 9, 0, tzinfo=timezone(timedelta(hours=8)))
            return ClockReading(point, point, "CONTROLLED_CONFIG5_REPAIR_TEST")

    try:
        workbench.execute(
            "initialize_account",
            {"command_key": "config5-repair-init", "initial_cash": "100000.00"},
        )
        minimal4 = _minimal()
        minimal4.pop("simulation_closeout_policy_id")
        derived4 = workbench.execute(
            "derive_account_configuration", {"minimal": minimal4}
        )["configuration"]
        saved4 = workbench.execute(
            "configure_account",
            {"command_key": "config5-repair-save-config4", "configuration": derived4},
        )
        bundle = _bundle()
        request5 = config.derive_account_request(
            _minimal(bundle=bundle),
            account_id=saved4["account_id"],
            initial_cash=saved4["initial_cash"],
        )
        manifest = request5["execution_bundle"]["policy_manifest"]
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        policy = paper_default_policy_from_manifest(manifest)
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
            policies={policy.policy_id: policy},
            calendars={request5["calendar_id"]: tuple(request5["schedule"]["trading_days"])},
            clock=_Clock(),
        )
        bound = ledger.bind_execution_policy(
            "config5-repair-bind-v7", 0,
            policy=policy,
            calendar_id=request5["calendar_id"],
            calendar_days=request5["schedule"]["trading_days"],
        )
        assert bound["status"] == "BOUND"

        repaired = config.repair_configuration_from_ledger(
            profile,
            profile_lease=lease,
            command_key="config5-repair-ledger",
        )
        saved = config.inspect_account_configuration(profile)["configuration"]
        assert repaired["schema"] == config.SCHEMA_V5
        assert saved["schema"] == config.SCHEMA_V5
        assert saved["execution_bundle"]["policy_manifest"] == manifest
        assert saved["team_role_routes"] == derived4["team_role_routes"]
        assert saved["minute_bar_source_provider_contract_ids"] == [_SOURCE_ID]
    finally:
        bootstrap.close()
        lease.close()


def test_explicit_configure_saves_v5_and_initializes_the_original_account_grant_once(
    tmp_path, monkeypatch,
):
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.budgeted import BudgetStore

    monkeypatch.setattr(config, "validate_config4_current_bindings", lambda *_a, **_k: None)
    profile = tmp_path / "profile-configure-v5"
    profile.mkdir()
    lease = _lease_support.at(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    from test_paper_account_config_v4 import _controlled_model_binding

    _controlled_model_binding(profile, profile_lease=lease)
    calls = []
    original = BudgetStore.ensure_model_usage_grant

    def _record_ensure(store, grant_id, grant_version, account_id, **kwargs):
        calls.append((grant_id, grant_version, account_id))
        return original(store, grant_id, grant_version, account_id, **kwargs)

    monkeypatch.setattr(BudgetStore, "ensure_model_usage_grant", _record_ensure)
    try:
        workbench.execute(
            "initialize_account",
            {"command_key": "config5-explicit-init", "initial_cash": "100000.00"},
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal(bundle=_bundle())}
        )["configuration"]
        saved = workbench.execute(
            "configure_account",
            {"command_key": "config5-explicit-save", "configuration": derived},
        )
        assert saved["schema"] == config.SCHEMA_V5
        expected = (
            saved["model_grant_id"],
            saved["model_grant_version"],
            saved["account_id"],
        )
        assert calls == [expected]
        store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=_lease_support.for_path(profile / 'model-budget.sqlite3'))
        store.assert_active(saved["model_grant_id"])
        grant = store.grant(saved["model_grant_id"])
        assert (grant.grant_id, grant.grant_version, grant.account_id) == (
            saved["model_grant_id"], saved["model_grant_version"], saved["model_account_id"],
        )
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("binding_kind", ["legacy_policy", "evolved_unbound"])
def test_config5_save_refuses_existing_non_v7_or_evolved_ledger(tmp_path, monkeypatch, binding_kind):
    import json
    import aq_next.persistence.ledger as ledger_module

    request = _derive5()
    profile = tmp_path / f"profile-{binding_kind}"
    profile.mkdir()
    # The helper first checks the normal owned ledger path. Its contents are
    # supplied by this read-only fake so this test cannot touch a real account.
    (profile / "paper.sqlite3").write_bytes(b"controlled-ledger-placeholder")
    if binding_kind == "legacy_policy":
        state = {
            "version": 0,
            "orders": [],
            "lots": [],
            "policy_bindings": {
                request["policy_id"]: json.dumps({
                    "implementation": "paper-default-policy/6",
                    "policy_id": request["policy_id"],
                }),
            },
            "calendar_bindings": {
                request["calendar_id"]: request["schedule"]["trading_days"],
            },
        }
    else:
        state = {
            "version": 1,
            "orders": [],
            "lots": [],
            "policy_bindings": {},
            "calendar_bindings": {},
        }

    class _ReadOnlyLedger:
        def __init__(self, *_args, **_kwargs):
            pass

        def snapshot(self):
            return state

    monkeypatch.setattr(ledger_module, "PaperLedgerStore", _ReadOnlyLedger)
    with pytest.raises(config.PaperAccountConfigError) as rejected:
        config._validate_config5_ledger_binding(
            profile, request, profile_lease=_lease_support.at(profile)
        )
    assert rejected.value.code == "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID"


class _MatchingMarketContract:
    def __init__(self, source_id: str = _SOURCE_ID):
        self.source_id = source_id

    def minute_bar_source_contract(self):
        manifest = _manifest()["minute_bar_source"]
        return {
            "contract_id": manifest["contract_id"],
            "provider_contract_id": self.source_id,
            "phase_contract_id": manifest["phase_contract_id"],
            "volume_unit": manifest["volume_unit"],
            "price_basis": manifest["price_basis"],
            "timestamp_basis": manifest["timestamp_basis"],
            "interval_seconds": manifest["interval_seconds"],
            "rule_version": manifest["rule_version"],
        }

    def partial_simulation_closeout_contract(self):
        return {
            "policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            "execution_mode": "PAPER_SIMULATION",
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
            "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
            "source_evidence_contract_id": "AQN-PAPER-MINUTE-BAR-SHARE/1",
            "source_provider_contract_id": self.source_id,
        }

    def resolve_partial_order(self, *_args):
        raise AssertionError("contract probe must not resolve an order")


def test_config5_fill_requires_exact_active_partial_and_minute_contracts():
    body = _body(_derive5())
    assert resources._config5_fill_contract_matches(body, _MatchingMarketContract()) is True
    assert resources._config5_fill_contract_matches(
        body, _MatchingMarketContract("UNSELECTED_SOURCE@1")
    ) is False
    assert resources._config5_fill_contract_matches(body, object()) is False


def test_config5_resources_do_not_probe_model_when_capacity_is_unknown(tmp_path, monkeypatch):
    request = _derive5()
    body = _body(request)
    tmp_path.mkdir(exist_ok=True)
    calls = {"probe": 0}

    class _Client:
        model_id = "quick-model"
        provider_id = "USER_CONFIGURED_OPENAI_COMPATIBLE"

    def _forbidden_probe(*_args, **_kwargs):
        calls["probe"] += 1
        return "UNEXPECTED_MODEL_CALL"

    monkeypatch.setattr(resources, "_verify_assembled_config4", lambda *_args: None)
    monkeypatch.setattr(
        resources,
        "_config4_model_resources",
        lambda *_args, **_kwargs: (
            _Client(), None, _forbidden_probe, None, None,
            "PAPER_TEAM_CAPACITY_NOT_QUALIFIED",
        ),
    )
    result = resources.build_product_runtime_resources(
        tmp_path,
        body,
        profile_lease=_lease_support.at(tmp_path),
        clock_override=lambda: None,
        trusted_clock_ready_override=False,
    )
    assert result.model_readiness_probe is None
    assert result.model_ready is False
    assert result.paper_fill_ready is False
    assert result.event_resolver is None
    assert calls["probe"] == 0


def test_config5_team_factory_binds_the_saved_manifest_before_router_construction(
    tmp_path, monkeypatch,
):
    import aq_next.research.team_factory as factory_module
    import aq_next.data.paper_market_data as market_data
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.budgeted import BudgetKind
    from aq_next.research.decision_pipeline import ResearchTask
    from aq_next.research.team_router import TrustedCapacityRegistry
    from aq_next.research.team_records import TeamRecordStore

    configuration = _body(_derive5())
    profile = tmp_path / "factory-profile"
    profile.mkdir()
    store = TeamRecordStore(profile, profile_lease=_lease_support.at(profile))
    now = datetime(2026, 10, 4, 9, 0, tzinfo=timezone(timedelta(hours=8)))
    captured = {}

    class _Router:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    class _Runner:
        def __init__(self, **kwargs):
            captured["runner_kwargs"] = kwargs

    monkeypatch.setattr(factory_module, "TrustedTeamRoleRouter", _Router)
    monkeypatch.setattr(factory_module, "ResearchTeamRunner", _Runner)
    monkeypatch.setattr(
        market_data,
        "registered_minute_bar_source_provider_contract_ids",
        lambda: (_ for _ in ()).throw(AssertionError("factory must not query live source registry")),
    )
    factory = factory_module.PaperTeamRunnerFactory(
        profile_dir=profile,
        configuration=configuration,
        record_store=store,
        route_clients={},
        capacity_registry=TrustedCapacityRegistry(),
        clock=lambda: ClockReading(now, now, "CONTROLLED_CONFIG5_FACTORY_TEST"),
        clock_ready=lambda: True,
    )
    task = ResearchTask(
        task_id="config5-factory-task",
        snapshot_id="snapshot-config5",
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
            "account_id": configuration["account_id"],
            "profile_id": "paper-profile:controlled",
            "account_profile_binding_id": "paper-account-profile:controlled",
        },
        model_grant_identity=(
            configuration["model_grant_id"],
            configuration["model_grant_version"],
            configuration["model_account_id"],
            BudgetKind.MODEL,
        ),
    )
    binding = captured["binding"]
    assert context.record_store is store
    assert captured["record_store"] is store
    assert binding["preset_digest"] == configuration["digest"]
    assert binding["usage_grant"] == {
        "grant_id": configuration["model_grant_id"],
        "version": configuration["model_grant_version"],
        "account_id": configuration["model_account_id"],
    }
    assert [row["role_id"] for row in binding["roles"]] == list(MODEL_ROLE_IDS)
    assert binding["roles"][0]["primary"] == configuration["team_role_routes"][0]["primary"]
    assert captured["runner_kwargs"]["record_store"] is store


def test_config5_team_factory_rejects_a_tampered_execution_manifest(tmp_path):
    import aq_next.research.team_factory as factory_module
    from aq_next.research.team_router import TrustedCapacityRegistry
    from aq_next.research.team_records import TeamRecordStore
    from aq_next.providers.budgeted import BudgetKind

    configuration = _body(_derive5())
    configuration["execution_bundle"]["policy_manifest"]["rules"][0]["max_quantity"] = 999
    profile = tmp_path / "factory-profile-invalid"
    profile.mkdir()
    with pytest.raises(factory_module.PaperTeamFactoryError) as rejected:
        factory_module.PaperTeamRunnerFactory(
            profile_dir=profile,
            configuration=configuration,
            record_store=TeamRecordStore(profile, profile_lease=_lease_support.at(profile)),
            route_clients={},
            capacity_registry=TrustedCapacityRegistry(),
            clock=lambda: None,
            clock_ready=lambda: True,
        )
    assert rejected.value.args == ("TEAM_FACTORY_CONFIGURATION_INVALID",)
