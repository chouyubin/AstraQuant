"""Offline vertical proof over original Paper owners, with synthetic source data.

This fixture exercises the generic intraday Paper contract. It does not use the
CONFIG/7 daily lifecycle, live providers, Windows credentials, or a real account.
"""

from datetime import datetime, timezone
from decimal import Decimal
import json

from aq_next.contracts import digest
from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_application import (
    PaperApplicationSpec,
    _assemble,
    _fill_command_key,
    _require_budget_file,
    _require_new_profile_state,
    _require_recovery_files,
    _validate_budget_binding,
    _validate_inputs,
    _validate_readiness_capability,
    _validated_configuration,
)
from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
from aq_next.paper_scheduler import BoundedClock, ScheduleManifest
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.team import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
from aq_next.research.team_factory import PaperTeamRunnerFactory
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry
from test_paper_application import _write_profile_manifest
from test_paper_team_runtime_v2 import _LedgerClock
from test_runtime_qualified_news_v1 import (
    _CUTOFF,
    _INSTRUMENT,
    _SYMBOL,
    _RuntimeRoleOpener,
    _one_security_snapshot_bytes,
    _qualified_registry,
)
from test_team_role_router import _counter, _route


_DAY, _NEXT_DAY = "2026-09-15", "2026-09-16"
_ACCOUNT = "offline-v2-paper-vertical"
_STRATEGY = "offline-v2-paper-strategy@1"
_GRANT = "offline-v2-paper-model-grant@1"
_MODEL = "offline-v2-paper-model"
_PROVIDER = "CONTROLLED_VERTICAL_FIXTURE"
_CALENDAR = "offline-v2-paper-calendar@1"
_EVENT_TIME = f"{_DAY}T10:01:00+08:00"


def _spec():
    policy = paper_default_policy_from_config(
        policy_id="offline-v2-paper-policy@1", known_at="2026-09-14T00:00:00+08:00",
        instruments=(_SYMBOL,), lower="0.01", upper="100.00", max_position_lots=8,
        max_cash_fraction="0.30", quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=200,
    )
    days = (_DAY, _NEXT_DAY)
    schedule = ScheduleManifest(
        "offline-v2-paper-schedule@1", 1, _CALENDAR, days, ("10:00:00",),
        "09:30:00", "11:30:00", "11:30:00", max_lateness_seconds=60,
    )
    return PaperApplicationSpec(
        mode="PAPER", account_id=_ACCOUNT, initial_cash="10000.00", strategy_version=_STRATEGY,
        policy=policy, calendar_id=_CALENDAR, calendar_days=days, schedule=schedule,
        symbols=(_SYMBOL,), model_grant_id=_GRANT, model_grant_version=1,
        model_account_id=_ACCOUNT, model_name=_MODEL, model_provider_id=_PROVIDER,
        data_binding_id="offline-source-fixture@1", clock_binding_id="offline-clock-fixture@1",
        model_ready=True, real_data_ready=True, trusted_clock_ready=True, paper_fill_ready=True,
    )


def _model_owners(profile, lease, records, clock, opener, registry, configuration_digest, *, create):
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    if create:
        budget.register_grant(BudgetGrant(
            _GRANT, 1, _ACCOUNT, BudgetKind.MODEL, "USD", Decimal("20"), Decimal("1"), 20, 128,
        ))
    route = _route(_MODEL, endpoint="http://127.0.0.1:1/v1", provider=_PROVIDER)
    route["capacity"].update(context_tokens=100_000, max_input_bytes=64_000)
    client = BudgetedModelClient(
        store=budget, grant_id=_GRANT,
        provider_config=LLMProviderConfig(
            provider_type="openai-compatible", base_url=route["endpoint_identity"],
            quick_model=_MODEL, deep_model=_MODEL, protocol=route["protocol"],
            deployment=route["deployment"], api_key_ref=route["credential_ref"],
            timeout=route["timeout_seconds"], max_retries=0,
            max_output_tokens=route["capacity"]["output_tokens"],
            max_input_bytes=route["capacity"]["max_input_bytes"],
            compatibility_profile="CONTROLLED_TEST",
        ),
        api_key=None, evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, _PROVIDER),
        request_worst_cost=Decimal("1"), max_output_tokens=route["capacity"]["output_tokens"],
        timeout_seconds=route["timeout_seconds"], max_response_bytes=route["capacity"]["max_response_bytes"],
        opener=opener,
    )
    factory = PaperTeamRunnerFactory(
        profile_dir=profile, record_store=records,
        configuration={
            "schema": "AQN-PAPER-ACCOUNT-CONFIG/4", "research_team_role_spec_version": ROLE_SPEC_VERSION,
            "team_role_routes": [{"role_id": role, "primary": route, "fallbacks": []} for role in MODEL_ROLE_IDS],
            "account_id": _ACCOUNT, "strategy_version": _STRATEGY,
            "model_account_id": _ACCOUNT, "model_grant_id": _GRANT, "model_grant_version": 1,
            "digest": configuration_digest,
        },
        route_clients={digest(route): client},
        capacity_registry=TrustedCapacityRegistry((CapacityQualification.for_bound_route(route, _counter),)),
        clock=clock, clock_ready=lambda: True, disclosure_registry=registry,
    )
    return client, factory


class _ResearchSources:
    def __init__(self, clock, *, recovery_only):
        self.clock = clock
        self.recovery_only = recovery_only
        self.snapshot = None

    def bind_runtime(self, runtime):
        self.runtime = runtime

    def __call__(self, task):
        assert not self.recovery_only, "cold replay must not acquire another snapshot"
        return self.snapshot

    def valuation(self, instrument_ids, target_date):
        # An artificial, current RAW price, returned through the real valuation validator.
        assert set(instrument_ids) <= {_INSTRUMENT}
        state = self.runtime._ledger.snapshot()
        reading = self.clock()
        body = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1", "account_id": state["account_id"],
            "ledger_version": state["version"], "target_date": target_date,
            "instrument_ids": list(instrument_ids), "provider_id": _PROVIDER,
            "clock_origin": reading.origin, "observed_at": reading.upper.isoformat(),
            "marks": [
                {
                    "instrument_id": instrument_id, "price": "10.00", "provider_id": _PROVIDER,
                    "price_basis": "RAW", "event_time": reading.lower.isoformat(),
                    "raw_row_digest": digest([instrument_id, reading.lower.isoformat(), "10.00"]),
                }
                for instrument_id in instrument_ids
            ],
        }
        return {**body, "digest": digest(body)}


class _ObservedEventFixture:
    """Available only after the scheduled acceptance; no provider I/O."""

    def __init__(self, clock):
        self.clock = clock
        self.event = None

    def resolve_order(self, order):
        if self.clock().lower < datetime.fromisoformat(_EVENT_TIME):
            return None
        terms = order["terms"]
        self.event = {
            "kind": "EVENT", "origin": "OBSERVED_FREE", "execution_mode": "PAPER_SIMULATION",
            "instrument_id": terms["instrument_id"], "target_date": terms["target_date"],
            "price_basis": "RAW", "policy_id": terms["policy_id"], "price": "10.00",
            "available_at": _EVENT_TIME, "occurred_at": _EVENT_TIME,
            "event_reference": "controlled-vertical-event@" + _EVENT_TIME,
            "timing_policy_id": terms["timing_policy_id"],
            "execution_policy_digest": order["execution_policy_digest"],
            "definition": "PAPER_SIMULATED_INTRADAY_QUOTE", "liquidity_basis": "PAPER_SIMULATED_QUOTE",
            "simulation_quantity": 10_000, "source_volume": 10_000, "source_provider": _PROVIDER,
            "source_quote_hash": digest([_PROVIDER, _EVENT_TIME, "10.00"]),
            "source_quote_time": _EVENT_TIME, "fee_resolution": "DETERMINED",
            "reference_interval_seconds": 60, "timestamp_alignment": "MINUTE",
        }
        return self.event


def _bounded(clock):
    reading = clock()
    return BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True)


def _app(profile, lease, spec, clock, opener, registry, fill_source, *, create):
    manifest = _validated_configuration(lease, spec)
    readiness = PaperRuntimeReadinessCapability(
        model_ready=True, data_ready=True, trusted_clock_ready=True, paper_fill_ready=True,
        model_evidence="CONTROLLED_MODEL_OPENER", data_evidence="CONTROLLED_SOURCE_BYTES",
        clock_evidence="CONTROLLED_VIRTUAL_CLOCK", fill_evidence="CONTROLLED_FILL_EVENT",
    )
    sources = _ResearchSources(clock, recovery_only=not create)
    store = TeamRecordStore(profile, profile_lease=lease)
    client, factory = _model_owners(
        profile, lease, store, clock, opener, registry, manifest.digest, create=create,
    )
    inputs = {
        "profile_lease": lease, "spec": spec,
        "snapshot_store": SnapshotStore(profile / "imports", profile_lease=lease),
        "budget_client": client, "ledger_clock": clock, "research_clock": lambda: clock().upper,
        "snapshot_resolver": sources, "price_resolver": None, "event_resolver": fill_source,
        "resource_closers": (),
    }
    validated = _validate_inputs(profile_dir=profile, **inputs)
    _require_budget_file(validated)
    _validate_budget_binding(client, spec)
    _validate_readiness_capability(readiness, spec=spec)
    if create:
        rollback_paths = _require_new_profile_state(validated)
    else:
        _require_recovery_files(validated)
        rollback_paths = ()
    # Use the production assembly shared by create and cold recovery. This
    # seam accepts a controlled v2 factory without DPAPI-backed configuration.
    app = _assemble(
        create=create, paths=validated, configuration_manifest=manifest,
        readiness_capability=readiness, valuation_resolver=sources.valuation,
        daily_listing_resolver=None, graph_runner=None, rollback_paths=rollback_paths,
        decision_schema_version=2, team_runner_factory=factory, team_record_store=store,
        **inputs,
    )
    return app, sources, store


def test_controlled_intraday_v2_single_symbol_schedules_fills_and_replays(tmp_path, monkeypatch):
    profile = tmp_path / "offline-paper-vertical"
    spec = _spec()
    clock = _LedgerClock()
    clock.value = f"{_DAY}T09:59:00+08:00"
    monkeypatch.setattr(
        "aq_next.execution.risk_policy_store._utc_now_iso",
        lambda: clock().upper.astimezone(timezone.utc).isoformat(),
    )
    opener = _RuntimeRoleOpener()
    registry, adapter, _ = _qualified_registry(clock)
    fill_source = _ObservedEventFixture(clock)
    profile.mkdir()
    _write_profile_manifest(profile, spec)

    with ProfileLease.acquire(profile) as lease:
        app, sources, store = _app(profile, lease, spec, clock, opener, registry, fill_source, create=True)
        runtime = sources.runtime
        # The PAPER_DEFAULT contract requires OBSERVED_FREE shape. These bytes
        # are manufactured for the fixture, not attestation of real market data.
        snapshot = runtime.import_snapshot(
            _one_security_snapshot_bytes(), cutoff=_CUTOFF, source_origin=SourceOrigin.OBSERVED_FREE,
        )
        sources.snapshot = snapshot
        try:
            assert app.control("offline-v2-resume", "RESUME")["scheduler"]["plan_state"] == "ACTIVE"
            policy_owner = app._ensure_risk_hub()["policy_store"]
            change = {"rules": {"round_max_orders": 1}}
            preview = policy_owner.preview_next_round(_ACCOUNT, 1, change)
            approval = policy_owner.confirm_next_round(
                _ACCOUNT, 1, change, approval_id="offline-v2-fixture-user-approval",
                candidate_digest=preview["candidate_digest"], confirmation="USER_INTENT",
            )
            assert approval["status"] == "PENDING"
            assert policy_owner.read(_ACCOUNT)["risk_policy_version"] == 1
            clock.value = f"{_DAY}T10:00:15+08:00"
            tick = app.tick(_bounded(clock))
            assert tick["status"] == "SUCCEEDED", tick
            outcome = tick["outcome"]
            assert outcome["acceptable_for_paper"] and outcome["model_real_ai_verified"] is False
            assert outcome["automatic_acceptance"] == "COMPLETED"
            accepted, = outcome["automatic_acceptances"]
            assert accepted["instrument_id"] == _INSTRUMENT and accepted["status"] == "ACCEPTED"
            order_id = accepted["receipt"]["order_id"]
            result_id, run_id = outcome["result_id"], outcome["team_run_id"]
            binding_hash = outcome["team_binding_hash"]
            assert runtime.team_reference_for_result(result_id) == (run_id, binding_hash)

            run = store.get_run(run_id)
            assert run["status"] == "COMPLETED" and run["result_id"] == result_id
            journals = store.list_requests(run_id)
            assert {row["request"]["role_id"] for row in journals} == set(MODEL_ROLE_IDS)
            assert len(journals) == len(MODEL_ROLE_IDS)
            assert [row[2] for row in opener.calls] == list(MODEL_ROLE_IDS)
            assert adapter.calls == 1
            for row in journals:
                (attempt,) = row["attempts"]
                assert attempt["start"]["record_schema"] == "AQN-TEAM-ROLE-ATTEMPT-START/3"
                assert attempt["result"]["status"] == row["result"]["status"] == "SUCCEEDED"
                # Check the actual persisted wire evidence, not the unfiltered
                # task envelope, against each successful response's citations.
                wire = attempt["start"]["wire_body"]["messages"][1]["content"]
                binding_json, evidence_json = wire.split("\nEvidence:\n", 1)
                wire_refs = {
                    entry["evidence_ref"] for entry in json.loads(evidence_json)["entries"]
                    if entry["instrument_id"] == _INSTRUMENT
                }
                assert wire_refs == set(json.loads(binding_json)["evidence_refs"])
                response = json.loads(row["result"]["response_content"])
                role = row["request"]["role_id"]
                citations = (
                    response["intents"] if role == "synthesizer"
                    else response["items"] if role == "counter_reviewer" else [response]
                )
                assert citations and all(
                    item["evidence_refs"] and set(item["evidence_refs"]) <= wire_refs
                    for item in citations
                )
            news = next(row for row in store.list_roles(run_id) if row["role_id"] == "evidence_service")
            assert news["conclusion"]["news_resolutions"][_INSTRUMENT]["status"] == "NO_EVENT"

            before_fill = runtime.read_ledger()
            order = before_fill["orders"][order_id]
            assert len(before_fill["orders"]) == 1 and before_fill["lots"] == []
            assert order["terms"]["quantity"] == 200
            assert order["terms"]["side"] == "BUY"
            assert order["risk_admission"]["round_key"] == tick["task_key"]
            assert order["risk_admission"]["risk_policy_version"] == 2
            assert policy_owner.read(_ACCOUNT) == {
                "risk_policy_version": 2, "policy": preview["candidate_policy"],
            }
            assert Decimal(order["reserved_cash"]) > Decimal("2000.00")
            assert before_fill["cash"] == spec.initial_cash

            clock.value = f"{_DAY}T10:02:00+08:00"
            app._process_pending_fills()
            after_fill = runtime.read_ledger()
            assert after_fill["orders"][order_id]["state"] == "FILLED", app._fill_errors
            assert after_fill["orders"][order_id]["reserved_cash"] == "0.00"
            assert after_fill["available_cash"] == after_fill["cash"]
            assert Decimal(after_fill["cash"]) < Decimal("8000.00")
            (lot,) = after_fill["lots"]
            assert lot["instrument_id"] == _INSTRUMENT and lot["quantity"] == 200
            assert lot["sellable_date"] == _NEXT_DAY
            fill_key = _fill_command_key(order_id, fill_source.event)
            fill_receipt = runtime._ledger.command_receipt(fill_key)
            assert fill_receipt["status"] == "COMMITTED"
        finally:
            app.close()

    def no_dispatch(*args, **kwargs):
        raise AssertionError("cold replay must not invoke the model")

    with ProfileLease.acquire(profile) as lease:
        app, sources, store = _app(
            profile, lease, spec, clock, no_dispatch, EquityDisclosureProviderRegistry(()),
            None, create=False,
        )
        recovered = sources.runtime
        try:
            assert app._scheduler.status()["last_task"]["outcome"] == outcome
            result, = recovered.recovered_results()
            assert result.result_id == result_id and result.task.decision_schema_version == 2
            assert result.provenance.snapshot_content_hash == snapshot.content_hash
            assert recovered.team_reference_for_result(result_id) == (run_id, binding_hash)
            assert store.list_requests(run_id) == journals
            assert recovered.read_ledger() == after_fill

            replay = recovered.accept_intent(
                result, instrument_id=_INSTRUMENT, target_date=_DAY,
                policy_id=spec.policy.policy_id, calendar_id=spec.calendar_id,
            )
            assert {key: replay[key] for key in accepted["receipt"]} == accepted["receipt"]
            assert replay["sizing"] == accepted["sizing"]
            assert recovered.confirm(fill_key, order_id, fill_source.event) == fill_receipt["result"]
            assert recovered.read_ledger() == after_fill
            assert adapter.calls == 1 and len(opener.calls) == len(MODEL_ROLE_IDS)
        finally:
            app.close()
