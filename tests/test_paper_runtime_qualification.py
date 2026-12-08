"""SOURCE lifecycle and real temp-profile checks; no production qualification.

Tests that patch the private collector exercise diagnostics only. A synthetic
collector cannot satisfy CONFIG/6 model.inference or issue a production runtime
capability; these tests keep that boundary explicit.
"""

from __future__ import annotations

import copy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import pickle
import sqlite3
from threading import Event, Thread

import pytest

import aq_next.paper_application as application_module
import aq_next.paper_runtime_qualification as qualification
import aq_next.paper_runtime_resources as resources_module
from aq_next.contracts import digest
from aq_next.paper_application import PaperApplicationError
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore

from test_paper_application_config6_static_open import (
    _assert_profile_unchanged, _make_account, _profile_observation,
)


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    clock_probes = []
    original_open = application_module.open_assembled_paper_application

    def static_open(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)

    def unavailable_clock(**_kwargs):
        clock_probes.append("static-clock-construction")
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "qualification-owned-profile", explicit_grant=True,
    )
    bootstrap.open_paper_application(command_key="qualification-static-open")
    bootstrap.bind_execution_policy(command_key="qualification-original-bind")
    resources = bootstrap._paper_resources
    policy = bootstrap.paper_application.spec.policy
    assert resources is not None
    # Read-only SOURCE diagnostics open the original App without workers.
    # Runtime lifecycle tests exercise worker close separately.
    yield profile, lease, bootstrap, body, resources, policy, clock_probes
    bootstrap.close()
    lease.close()


def _inspect(runtime):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    return resources.inspect_runtime_qualification(profile_lease=lease, execution_policy=policy)


@pytest.fixture
def bounded_model_runtime(tmp_path, monkeypatch, request):
    """Original saved-route producer and Config6 owners; controlled local I/O only."""
    from dataclasses import asdict
    from types import SimpleNamespace

    import test_paper_account_config_v6_static as config_fixture
    from test_team_capacity_owner_q5 import _config6_application_with_model_factory
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from aq_next.providers.team_model_config import default_team_model_config
    from aq_next.research.team_capacity import build_config4_team_role_routes

    source = getattr(request, "param", "UNKNOWN")
    original_minimal = config_fixture._minimal6
    original_open = application_module.open_assembled_paper_application

    def static_open(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)

    def bounded_minimal(**kwargs):
        minimal = original_minimal(**kwargs)
        route = minimal["team_role_routes"][0]["primary"]
        settings = asdict(LLMProviderConfig(
            provider_type="openai-compatible", base_url=route["endpoint_identity"],
            quick_model=route["requested_model_id"], deep_model=route["requested_model_id"],
            timeout=route["timeout_seconds"], max_retries=0, enabled=True,
            protocol=route["protocol"], deployment=route["deployment"],
            api_key_ref=route["credential_ref"],
        ))
        if source != "UNKNOWN":
            settings.update(
                capacity_context_tokens=32768, capacity_context_source=source,
                capacity_context_source_ref="CONTROLLED_METADATA_NOT_TOKEN_MEASUREMENT",
                capacity_context_observed_at="2026-10-05T00:00:00+00:00",
                capacity_context_model_id=route["requested_model_id"],
            )
        minimal["team_role_routes"] = build_config4_team_role_routes(
            settings, default_team_model_config(), max_input_bytes=4096,
            max_output_tokens=32, timeout_seconds=5, max_response_bytes=65536,
            unknown_observed_at="2026-10-05T00:00:00+00:00",
        )
        return minimal

    monkeypatch.setattr(config_fixture, "_minimal6", bounded_minimal)
    context = _config6_application_with_model_factory(tmp_path, monkeypatch)
    profile, lease, bootstrap, body, app, resources, calls = context
    factory = resources.research_team_runner_factory
    at = datetime(2026, 10, 6, 2, tzinfo=timezone.utc)
    try:
        assert app._auto_tick is False
        assert app._scheduler_thread is app._research_thread is app._source_thread is None
        yield SimpleNamespace(
            profile=profile, lease=lease, bootstrap=bootstrap, body=body, app=app,
            resources=resources, calls=calls, factory=factory,
            owner=resources._runtime_qualification_owner,
            capacity_owner=factory._capacity_registry.capacity_owner,
            reading=ClockReading(at, at, "CONTROLLED_BOUNDED_POLICY_CHECK"),
        )
    finally:
        bootstrap.close()
        lease.close()


def test_bounded_capacity_is_a_policy_dependency_without_token_qualification(
    bounded_model_runtime, monkeypatch,
):
    case = bounded_model_runtime
    route = case.body["team_role_routes"][0]["primary"]
    route_hash = digest(route)
    client = case.factory._route_clients[route_hash]
    status = case.capacity_owner.inspect_route(
        route, client, configuration_digest=case.body["digest"],
        grant_identity=client.usage_grant_identity,
    )
    assert status.state == "BOUNDED"
    assert status.code == "PAPER_TEAM_CAPACITY_BOUNDED_REQUEST_POLICY"
    assert route["capacity"]["context_tokens"] is None
    assert route["capacity"]["capacity_basis"]["kind"] == "CONSERVATIVE_UNKNOWN"
    assert case.factory._capacity_registry.qualification(route_hash) is None
    before = _profile_observation(case.profile, case.lease)
    rows = case.owner._route_dependencies(case.body, case.reading, profile_lease=case.lease)
    capacities = [row for row in rows if row.key.endswith(".capacity")]
    assert len(capacities) == 5
    assert all(row.state == "BOUNDED_REQUEST_POLICY" and row.reason_code is None
               for row in capacities), [row.as_dict() for row in capacities]
    assert all(row.state == "VERIFIED" for row in rows if not row.key.endswith(".capacity"))
    assert {row.evidence_digest for row in capacities} == {digest({
        "route_digest": route_hash, "capacity": route["capacity"],
        "owner_generation": status.owner_generation,
        "revocation_generation": status.revocation_generation, "source_id": None,
        "qualification_kind": "BOUNDED_REQUEST_POLICY", "owner_state": "BOUNDED",
        "owner_code": status.code, "configuration_digest": case.body["digest"],
        "usage_grant": list(client.usage_grant_identity[:3]),
        "timeout_seconds": route["timeout_seconds"], "concurrency_limit": route["concurrency_limit"],
    })}
    assert all(qualification._dependency_satisfied(row) for row in rows)

    def forbidden_counter(*_args, **_kwargs):
        pytest.fail("bounded policy must not obtain or invoke a token counter")

    monkeypatch.setattr(case.factory._capacity_registry, "qualification", forbidden_counter)
    assert case.owner._route_dependencies(
        case.body, case.reading, profile_lease=case.lease,
    ) == rows
    assert case.calls == []
    _assert_profile_unchanged(case.profile, case.lease, before)


@pytest.mark.parametrize("bounded_model_runtime", ["MANUAL_DECLARED", "PROVIDER_REPORTED"], indirect=True)
def test_bounded_capacity_preserves_metadata_and_requires_an_observed_time(bounded_model_runtime):
    from aq_next.persistence.ledger import ClockReading

    case = bounded_model_runtime
    before = _profile_observation(case.profile, case.lease)
    route = case.body["team_role_routes"][0]["primary"]
    original = copy.deepcopy(route)
    assert route["capacity"]["context_tokens"] == 32768
    assert route["capacity"]["token_count_method"]["method_id"] == "TOKEN_COUNT_NOT_ESTIMATED"
    rows = case.owner._route_dependencies(case.body, case.reading, profile_lease=case.lease)
    assert all(row.state == "BOUNDED_REQUEST_POLICY" for row in rows if row.key.endswith(".capacity"))
    at = datetime(2026, 10, 4, tzinfo=timezone.utc)
    for reading in (None, ClockReading(at, at, "CONTROLLED_BEFORE_METADATA")):
        rows = case.owner._route_dependencies(case.body, reading, profile_lease=case.lease)
        assert all(row.reason_code == "PAPER_TEAM_CAPACITY_TIME_NOT_QUALIFIED"
                   for row in rows if row.key.endswith(".capacity"))
    assert route == original
    assert case.calls == []
    _assert_profile_unchanged(case.profile, case.lease, before)


def test_bounded_capacity_rejects_unowned_changed_revoked_and_retired_policy(
    bounded_model_runtime, monkeypatch,
):
    from aq_next.research.team_router import TrustedCapacityRegistry

    case = bounded_model_runtime
    before = _profile_observation(case.profile, case.lease)

    def capacity_rows(body=None):
        return [row for row in case.owner._route_dependencies(
            body if body is not None else case.body, case.reading, profile_lease=case.lease,
        ) if row.key.endswith(".capacity")]

    initial = capacity_rows()
    assert all(row.state == "BOUNDED_REQUEST_POLICY" for row in initial)
    for change in ("configuration", "grant", "metadata", "limits", "missing_policy"):
        body = copy.deepcopy(case.body)
        if change == "configuration":
            body["digest"] = "f" * 64
        elif change == "grant":
            body["model_grant_version"] += 1
        else:
            for role in body["team_role_routes"]:
                cap = role["primary"]["capacity"]
                if change == "metadata":
                    cap["capacity_basis"]["source_ref"] = "OTHER_METADATA"
                elif change == "limits":
                    cap["max_input_bytes"] += 1
                else:
                    cap.pop("admission_mode")
        rows = capacity_rows(body)
        expected = ("PAPER_TEAM_CAPACITY_BASIS_UNKNOWN" if change == "missing_policy"
                    else "PAPER_TEAM_CAPACITY_BINDING_MISMATCH")
        assert all(row.state == "NOT_READY" and row.reason_code == expected for row in rows), change

    with monkeypatch.context() as scoped:
        scoped.setattr(case.factory, "_capacity_registry", TrustedCapacityRegistry())
        assert all(row.reason_code == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED" for row in capacity_rows())
    route_hash, client = next(iter(case.factory._route_clients.items()))
    with monkeypatch.context() as scoped:
        scoped.setattr(client, "_max_input_bytes", client.max_input_bytes + 1)
        assert all(row.state == "NOT_READY" for row in capacity_rows())

    assert case.capacity_owner.revoke_route(route_hash) == 1
    assert all(row.reason_code == "PAPER_TEAM_CAPACITY_REVOKED" for row in capacity_rows())
    reissued = case.capacity_owner.reissue_route(route_hash)
    assert reissued.state == "BOUNDED" and reissued.revocation_generation == 2
    renewed = capacity_rows()
    assert all(row.state == "BOUNDED_REQUEST_POLICY" for row in renewed)
    assert {row.evidence_digest for row in renewed} != {row.evidence_digest for row in initial}
    assert case.capacity_owner.revoke_all() == reissued.owner_generation + 1
    assert all(row.reason_code == "PAPER_TEAM_CAPACITY_OWNER_RETIRED" for row in capacity_rows())
    assert case.calls == []
    _assert_profile_unchanged(case.profile, case.lease, before)


def test_bounded_policy_does_not_admit_unknown_or_revoked_model_grant(bounded_model_runtime):
    case = bounded_model_runtime
    financial = case.app._runtime.read_ledger()

    def check_grants(expected):
        rows = case.owner._route_dependencies(case.body, case.reading, profile_lease=case.lease)
        assert all(row.state == "BOUNDED_REQUEST_POLICY" for row in rows if row.key.endswith(".capacity"))
        assert all(row.reason_code == expected for row in rows if row.key.endswith(".grant"))
        assert not all(qualification._dependency_satisfied(row) for row in rows)

    connection = sqlite3.connect(case.profile / "model-budget.sqlite3", isolation_level=None)
    try:
        with case.lease.commit_operation():
            assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
            connection.execute("BEGIN IMMEDIATE")
        check_grants("PAPER_MODEL_GRANT_STATE_UNKNOWN")
    finally:
        connection.rollback()
        connection.close()
    BudgetStore(case.profile / "model-budget.sqlite3", profile_lease=case.lease).revoke_grant(
        case.body["model_grant_id"],
    )
    check_grants("PAPER_MODEL_GRANT_REVOKED")
    assert case.app._runtime.read_ledger() == financial
    assert case.calls == []


def test_bounded_dependencies_reach_original_preflight_and_receipt_gates(
    bounded_model_runtime, monkeypatch,
):
    case = bounded_model_runtime
    lifecycle = case.owner._inference_qualification
    before = _profile_observation(case.profile, case.lease)
    rows = case.owner._route_dependencies(case.body, case.reading, profile_lease=case.lease)
    bounded = next(row for row in rows if row.key.endswith(".capacity"))
    for key in ("market.pit", "news.source_rights", "trusted_clock", "configuration",
                "model.route.market_analyst.primary.grant", "unknown.capacity",
                "model.route.unknown.primary.capacity", "model.route.market_analyst.fallback0.capacity"):
        assert not qualification._dependency_satisfied(replace(bounded, key=key)), key
    assert qualification._dependency_satisfied(replace(bounded, key="model.route.market_analyst.fallback1.capacity"))
    assert not qualification._dependency_satisfied(replace(bounded, state="UNKNOWN"))
    assert not qualification._dependency_satisfied(replace(bounded, evidence_digest=None))

    # Slice the aggregation input to the real owner-checked model rows only.
    # This does not supply any missing Source/clock/inference authority.
    monkeypatch.setattr(case.owner, "_collect", lambda **_kwargs: rows)
    report = case.owner.inspect(resources=case.resources, profile_lease=case.lease,
                                execution_policy=case.app.spec.policy)
    assert report.state == "READY_FOR_PUBLICATION"
    assert case.owner._published is None and lifecycle._receipt is None
    assert all(row["state"] == "BOUNDED_REQUEST_POLICY" for row in report.as_dict()["dependencies"]
               if row["key"].endswith(".capacity"))

    source_checks = []
    original_sources = lifecycle._static_source_dependencies

    def observe_original_sources(*args, **kwargs):
        source_checks.append(True)
        return original_sources(*args, **kwargs)

    monkeypatch.setattr(lifecycle, "_static_source_dependencies", observe_original_sources)
    blockers = lifecycle._preflight(case.resources, case.app, case.lease, case.app.spec.policy)
    assert source_checks == [True]
    assert blockers and not any("CAPACITY" in code for code in blockers)

    # Observe entry past the dependency gate without replacing any receipt
    # validation. The original missing-receipt gate must still reject.
    owner_reads = []
    original_owner_ref = lifecycle._owner_ref

    def observe_original_owner():
        owner_reads.append(True)
        return original_owner_ref()

    monkeypatch.setattr(lifecycle, "_owner_ref", observe_original_owner)
    assert lifecycle.adopt_runtime_publication_generation(
        prior_generation=case.owner._generation, published_generation=case.owner._generation + 1,
        dependencies=rows, resources=case.resources, profile_lease=case.lease,
        execution_policy=case.app.spec.policy,
    ) is False
    assert owner_reads == [True]
    for invalid in (replace(bounded, key="trusted_clock"), replace(bounded, state="UNKNOWN")):
        invalid_rows = (*rows, invalid)
        monkeypatch.setattr(case.owner, "_collect", lambda **_kwargs: invalid_rows)
        source_checks.clear()
        assert lifecycle._preflight(case.resources, case.app, case.lease, case.app.spec.policy) == (
            "PAPER_RUNTIME_QUALIFICATION_PREFLIGHT_FAILED",
        )
        assert source_checks == []
        owner_reads.clear()
        assert lifecycle.adopt_runtime_publication_generation(
            prior_generation=case.owner._generation, published_generation=case.owner._generation + 1,
            dependencies=invalid_rows, resources=case.resources, profile_lease=case.lease,
            execution_policy=case.app.spec.policy,
        ) is False
        assert owner_reads == []
    assert lifecycle._active_permit is None and lifecycle._receipt is None
    assert case.owner._published is None and case.calls == []
    _assert_profile_unchanged(case.profile, case.lease, before)


def test_failed_first_runtime_bind_can_close_and_reopen_cleanly(tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application
    from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError

    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, _body = _make_account(
        tmp_path, monkeypatch, "qualification-bind-retry-profile", explicit_grant=True,
    )
    original_bind = ApplicationRuntime._bind_phase_valuation_consumer
    bind_calls = 0

    def fail_after_first_bind(self, application, resources, phase_owner, reader):
        nonlocal bind_calls
        result = original_bind(self, application, resources, phase_owner, reader)
        bind_calls += 1
        if bind_calls == 1:
            raise ApplicationRuntimeError(
                "CONTROLLED_POST_BIND_FAILURE", "test-only failure after Runtime bind",
            )
        return result

    retry_bootstrap = None
    try:
        with monkeypatch.context() as patch:
            patch.setattr(ApplicationRuntime, "_bind_phase_valuation_consumer", fail_after_first_bind)
            with pytest.raises(BootstrapApplicationError) as rejected:
                bootstrap.open_paper_application(command_key="qualification-bind-fail-once")
        assert rejected.value.code == "CONTROLLED_POST_BIND_FAILURE"

        failed_app = bootstrap.paper_application
        failed_resources = bootstrap._paper_resources
        assert failed_app is not None and failed_resources is not None
        failed_phase_owner = failed_resources.snapshot_resolver.__self__
        inference = failed_resources._runtime_qualification_owner._inference_qualification
        assert failed_phase_owner._runtime is None
        assert inference._application_ref is None
        assert failed_app._runtime._phase_valuation_binding is None
        assert failed_app._runtime_qualification_resources is None
        assert failed_app._runtime.read_ledger()["orders"] == {}

        bootstrap.close()
        retry_bootstrap = create_bootstrap_application(profile, lease)
        opened = retry_bootstrap.open_paper_application(
            command_key="qualification-bind-retry-open",
        )
        assert opened["host_origin"] == "OPENED_NOW"
        app = retry_bootstrap.paper_application
        resources = retry_bootstrap._paper_resources
        assert app is not None and resources is not None
        phase_owner = resources.snapshot_resolver.__self__
        inference = resources._runtime_qualification_owner._inference_qualification
        assert phase_owner._runtime is app._runtime
        assert inference._application_ref is not None
        assert inference._application_ref() is app
        assert app._runtime._phase_valuation_binding[0] is app
        assert app._runtime._phase_valuation_binding[1] is resources
        assert retry_bootstrap.bind_execution_policy(
            command_key="qualification-bind-retry-policy",
        )["status"] == "BOUND"
        assert app._runtime.read_ledger()["orders"] == {}
        assert bind_calls == 1
    finally:
        if retry_bootstrap is not None:
            retry_bootstrap.close()
        bootstrap.close()
        lease.close()


def _controlled_consumer_publication(runtime, monkeypatch):
    """Install the same private CONTROLLED capability used by consumer tests."""
    _profile, lease, bootstrap, _body, resources, _policy, _probes = runtime
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    rows = (qualification._verified(
        "controlled.consumer_activation", {"scope": "SOURCE_WIRING_ONLY"},
    ),)
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: rows)
    owner._generation = 1
    capability = qualification.PaperRuntimeQualifiedCapability(
        owner=owner, lease=lease, generation=owner._generation,
        binding_digest=owner._binding_digest(json.loads(owner._configuration_json)),
        evidence_digest=digest([row.as_dict() for row in rows]),
        _token=qualification._CAPABILITY_TOKEN,
    )
    owner._published = capability
    monkeypatch.setattr(owner, "publish", lambda **_kwargs: capability)
    report = app.qualify_runtime()
    assert report["state"] == "QUALIFIED"
    assert app._runtime_qualified_capability is capability
    return app, resources, capability


def test_same_owner_consumer_publication_is_idempotent(runtime, monkeypatch):
    _profile, _lease, bootstrap, _body, _resources, _policy, _probes = runtime
    app, resources, capability = _controlled_consumer_publication(runtime, monkeypatch)
    runner = app._scheduler._runner
    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    binding = app._runtime._phase_valuation_binding
    reader = app._runtime_qualification_scope_reader
    before = (
        app._runtime_qualification_resources,
        app._runtime_qualified_capability,
        app._runtime_execution_owner,
        app._event_resolver,
        runner._event_resolver,
        coordinator._price_resolver,
        coordinator._phase_selection_resolver,
        coordinator._phase_selection_resources_scope_digest,
        binding,
        reader,
        app.spec,
    )

    app._bind_runtime_qualification_owner(resources)
    app._bind_runtime_qualification_owner(resources)

    after = (
        app._runtime_qualification_resources,
        app._runtime_qualified_capability,
        app._runtime_execution_owner,
        app._event_resolver,
        runner._event_resolver,
        coordinator._price_resolver,
        coordinator._phase_selection_resolver,
        coordinator._phase_selection_resources_scope_digest,
        app._runtime._phase_valuation_binding,
        app._runtime_qualification_scope_reader,
        app.spec,
    )
    assert all(left is right for left, right in zip(before, after))
    assert app._runtime_qualified_capability is capability


@pytest.mark.parametrize("changed", ["foreign_resources", "stale_scope_reader", "invalid_resources"])
def test_rejected_rebind_preserves_published_owner_and_consumers(runtime, monkeypatch, changed):
    app, resources, capability = _controlled_consumer_publication(runtime, monkeypatch)
    runner = app._scheduler._runner
    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    original = {
        "resources": app._runtime_qualification_resources,
        "capability": app._runtime_qualified_capability,
        "execution_owner": app._runtime_execution_owner,
        "app_event": app._event_resolver,
        "runner_event": runner._event_resolver,
        "quote": coordinator._price_resolver,
        "resolver": coordinator._phase_selection_resolver,
        "reader": coordinator._phase_selection_resources_scope_digest,
        "runtime_binding": app._runtime._phase_valuation_binding,
    }
    reader_sentinel = lambda: "foreign-scope"
    original_store = resources.snapshot_store
    if changed == "foreign_resources":
        supplied = replace(resources)
    elif changed == "stale_scope_reader":
        coordinator._phase_selection_resources_scope_digest = reader_sentinel
        supplied = resources
    else:
        resources.snapshot_store = object()
        supplied = resources
    expected_reader = reader_sentinel if changed == "stale_scope_reader" else original["reader"]
    try:
        with pytest.raises(PaperApplicationError) as rejected:
            app._bind_runtime_qualification_owner(supplied)
        assert rejected.value.code in {
            "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH",
            "PHASE_VALUATION_BINDING_MISMATCH",
        }
        assert app._runtime_qualification_resources is original["resources"]
        assert app._runtime_qualified_capability is original["capability"] is capability
        assert app._runtime_execution_owner is original["execution_owner"]
        assert app._event_resolver is original["app_event"]
        assert runner._event_resolver is original["runner_event"]
        assert coordinator._price_resolver is original["quote"]
        assert coordinator._phase_selection_resolver is original["resolver"]
        assert coordinator._phase_selection_resources_scope_digest is expected_reader
        assert app._runtime._phase_valuation_binding is original["runtime_binding"]
    finally:
        resources.snapshot_store = original_store
        coordinator._phase_selection_resources_scope_digest = original["reader"]


def _controlled_collector(monkeypatch, runtime):
    """Private SOURCE fixture; publication authority is not a product claim."""
    profile, lease, _bootstrap, body, resources, _policy, _probes = runtime
    rows = (
        qualification._verified("configuration", {"digest": body["digest"]}),
        qualification._verified("profile_lease", {"root": list(lease._root_identity)}),
        qualification._verified("execution_policy", {"policy_digest": body["policy_digest"]}),
        qualification._verified("trusted_clock", {"binding_id": body["clock_binding_id"]}),
        qualification._verified("controlled.fixture", {"scope": "SOURCE_LIFECYCLE_ONLY"}),
    )
    owner = resources._runtime_qualification_owner
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: rows)
    return owner, rows


def test_normal_static_resources_diagnose_every_missing_owner_without_side_effects(runtime):
    profile, lease, _bootstrap, body, resources, _policy, probes = runtime
    before = _profile_observation(profile, lease)
    calls_before = list(probes)
    report = _inspect(runtime)
    dto = report.as_dict()
    assert dto["schema"] == qualification.QUALIFICATION_SCHEMA
    assert dto["state"] == "NOT_READY"
    assert dto["account_id"] == body["account_id"]
    assert dto["configuration_digest"] == body["digest"]
    assert dto["policy_digest"] == body["policy_digest"]
    assert dto["broker_capability"] is False and dto["live_capability"] is False
    rows = {row.key: row for row in report.dependencies}
    assert rows["configuration"].state == "VERIFIED"
    assert rows["execution_policy"].state == "VERIFIED"
    assert rows["profile_lease"].state == "VERIFIED"
    assert rows["account.authority"].state == "VERIFIED"
    assert rows["trusted_clock"].reason_code == "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
    assert rows["market.pit"].reason_code == "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED"
    assert rows["news.coverage"].reason_code == "PAPER_NEWS_SOURCE_NOT_READY"
    assert rows["model.inference"].reason_code == "PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED"
    assert rows["model.usage_store"].reason_code == "PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED"
    for role in body["team_role_routes"]:
        assert rows[f"model.route.{role['role_id']}.primary.client"].state == "NOT_READY"
        assert rows[f"model.route.{role['role_id']}.primary.grant"].state == "VERIFIED"
        assert rows[f"model.route.{role['role_id']}.primary.capacity"].state == "NOT_READY"
    phases = body["execution_bundle"]["policy_manifest"]["phase_execution"]["phases"]
    for phase in phases:
        assert rows["execution.phase." + phase["phase_id"]].reason_code == "PHASE_PROVIDER_NOT_READY"
    assert probes == calls_before
    assert resources.model_ready is resources.data_ready is resources.paper_fill_ready is False
    _assert_profile_unchanged(profile, lease, before)


def test_caller_ready_flags_and_probe_cannot_publish_config6(runtime):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    calls = []
    resources.model_ready = resources.data_ready = resources.paper_fill_ready = resources.trusted_clock_ready = True
    resources.model_readiness_probe = lambda: calls.append("forged-probe") or "READY"
    assert _inspect(runtime).state == "NOT_READY"
    with pytest.raises(resources_module.PaperRuntimeResourceError) as rejected:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert rejected.value.report is not None
    assert "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED" in rejected.value.report.reason_codes
    with pytest.raises(resources_module.PaperRuntimeResourceError) as old_guard:
        resources.ensure_model_ready()
    assert old_guard.value.code == "PAPER_APPLICATION_CONFIG6_CAPABILITY_NOT_READY"
    assert calls == []


def test_binding_is_full_detached_canonical_configuration(runtime):
    _profile, _lease, _bootstrap, body, resources, _policy, _probes = runtime
    binding = resources.runtime_qualification_binding()
    assert json.loads(binding["configuration_canonical_json"]) == body
    assert json.loads(binding["execution_bundle_canonical_json"]) == body["execution_bundle"]
    assert json.loads(binding["phase_execution_binding_canonical_json"]) == body["phase_execution_binding"]
    binding["configuration_canonical_json"] = "{}"
    assert json.loads(resources.runtime_qualification_binding()["configuration_canonical_json"]) == body


def test_public_resource_constructor_cannot_issue_qualification(runtime):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    clone = replace(resources)
    with pytest.raises(resources_module.PaperRuntimeResourceError) as rejected:
        clone.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_OWNER_NOT_ISSUED"
    clone._runtime_qualification_owner = resources._runtime_qualification_owner
    with pytest.raises(resources_module.PaperRuntimeResourceError) as wrong_owner:
        clone.runtime_qualification_binding()
    assert wrong_owner.value.code == "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"


def test_foreign_and_released_lease_fail_before_dependency_collection(runtime, tmp_path, monkeypatch):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    owner = resources._runtime_qualification_owner
    calls = []
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: calls.append("collect") or ())
    with ProfileLease.acquire(tmp_path / "foreign-profile") as foreign:
        report = resources.inspect_runtime_qualification(profile_lease=foreign, execution_policy=policy)
        assert report.reason_codes == ("PAPER_RUNTIME_QUALIFICATION_LEASE_MISMATCH",)
    report = resources.inspect_runtime_qualification(profile_lease=foreign, execution_policy=policy)
    assert report.reason_codes == ("PROFILE_LEASE_NOT_OWNER",)
    assert calls == []
    lease.assert_owner()


def test_changed_resources_do_not_rebind_the_issued_owner(runtime):
    _profile, _lease, _bootstrap, _body, resources, _policy, _probes = runtime
    resources.snapshot_resolver = lambda _task: None
    report = _inspect(runtime)
    assert "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CHANGED" in report.reason_codes
    assert report.state == "NOT_READY"


def test_config_body_change_even_with_valid_rehash_is_rejected(runtime):
    profile, lease, _bootstrap, body, _resources, _policy, _probes = runtime
    import aq_next.paper_account_config as config

    original = (profile / config.FILE_NAME).read_bytes()
    modified = copy.deepcopy(body)
    modified["command_key"] = body["command_key"] + "-changed"
    modified["digest"] = config._body_digest(modified)
    try:
        with lease.commit_operation():
            lease.assert_store_path(profile / config.FILE_NAME)
            (profile / config.FILE_NAME).write_text(
                config._canonical(modified) + "\n", encoding="utf-8",
            )
        report = _inspect(runtime)
        assert "PAPER_CONFIG6_RECOVERY_BINDING_INVALID" in report.reason_codes
    finally:
        with lease.commit_operation():
            lease.assert_store_path(profile / config.FILE_NAME)
            (profile / config.FILE_NAME).write_bytes(original)


def test_policy_identity_mismatch_is_not_a_generic_data_failure(runtime):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    different = replace(policy, policy_id=policy.policy_id + "-foreign")
    report = resources.inspect_runtime_qualification(profile_lease=lease, execution_policy=different)
    assert "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH" in report.reason_codes


@pytest.mark.parametrize(("updates", "reason"), [
    ({"read_enabled": False}, "READ_REVOKED"),
    ({"hard_lock": True}, "PAPER_RUNTIME_QUALIFICATION_ACCOUNT_RECOVERY_REQUIRED"),
])
def test_account_authority_honors_original_audited_permissions(runtime, updates, reason):
    from test_account_summary_audit import _trusted_fixture_state
    import _lease_support

    profile, lease, _bootstrap, _body, _resources, _policy, _probes = runtime
    # This fixture already owns the profile. Publish that identical Lease for
    # the cross-module helper rather than attempting a second acquisition.
    _lease_support.publish(lease)
    _trusted_fixture_state(profile, **updates)
    before = _profile_observation(profile, lease)
    rows = {row.key: row for row in _inspect(runtime).dependencies}
    assert rows["account.authority"].state == "NOT_READY"
    assert rows["account.authority"].reason_code == reason
    assert rows["execution_policy"].state == "VERIFIED"
    _assert_profile_unchanged(profile, lease, before)


def test_original_pause_does_not_revoke_account_qualification_identity(runtime):
    _profile, _lease, bootstrap, _body, _resources, _policy, _probes = runtime
    before = next(row for row in _inspect(runtime).dependencies if row.key == "account.authority")
    ledger = bootstrap.paper_application._runtime._ledger
    state = ledger.snapshot()
    ledger.control("qualification-original-pause", state["version"], "pause")
    after = next(row for row in _inspect(runtime).dependencies if row.key == "account.authority")
    assert ledger.snapshot()["new_enabled"] is False
    assert before.state == after.state == "VERIFIED"
    assert before.evidence_digest == after.evidence_digest


def test_original_lost_durable_acceptance_is_not_qualified_as_recovered(tmp_path, monkeypatch):
    """Original CONTROLLED Ledger timing fixture; no production acceptance."""
    from test_ledger_partial_fills import DAY_1, accept, make_store, terms
    from aq_next.persistence.profile_lease import ProfileLease

    profile_lease = ProfileLease.acquire(tmp_path)
    try:
        store, _clock = make_store(
            tmp_path, profile_lease=profile_lease,
            at=f"{DAY_1}T09:59:59+08:00",
        )

        def lose_receipt(stage):
            if stage == "after_commit":
                raise RuntimeError("CONTROLLED_LOST_ACCEPT_RESPONSE")

        store.fault = lose_receipt
        with pytest.raises(RuntimeError, match="CONTROLLED_LOST_ACCEPT_RESPONSE"):
            accept(store, "qualification-lost-accept", terms(quantity=10, freeze="10:01:50"))
        assert store.snapshot()["timing_pending"]
        before = store.path.read_bytes()
        import threading

        connection_threads = []
        original_connect = qualification.sqlite3.connect

        def scoped_connect(*args, **kwargs):
            thread_id = threading.get_ident()
            assert store.profile_lease._sqlite_connection_scopes.get(thread_id) == 1
            connection_threads.append(thread_id)
            return original_connect(*args, **kwargs)

        monkeypatch.setattr(qualification.sqlite3, "connect", scoped_connect)
        state, pending = qualification._read_only_owner_state(
            store.path,
            qualification._read_account_qualification_state,
            profile_lease=store.profile_lease,
        )
        result = qualification._account_authority_dependency(state, pending)
        assert result.reason_code == "PAPER_RUNTIME_QUALIFICATION_ACCOUNT_RECOVERY_REQUIRED"
        assert connection_threads == [threading.get_ident()]
        assert store.profile_lease._sqlite_connection_scopes == {}
        assert store.path.read_bytes() == before
    finally:
        profile_lease.close()


@pytest.mark.parametrize("shadow", [None, "_connect", "reserve", "_verify_integrity", "_refresh_grant_integrity"])
def test_usage_writer_identity_never_opens_or_reserves(runtime, monkeypatch, shadow):
    profile, lease, _bootstrap, _body, _resources, _policy, _probes = runtime
    # Use a real owner bound by the original constructor to this fixture's
    # Lease. Qualification below is introspection-only; construction happens
    # before the unchanged-profile snapshot and the SQLite-open spy.
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    assert store._profile_lease is lease
    assert store.path.resolve(strict=True) == (profile / "model-budget.sqlite3").resolve(strict=True)
    assert lease._sqlite_connection_scopes == {}
    calls = []
    original_sqlite_connect = sqlite3.connect

    def unexpected_sqlite_connect(*args, **kwargs):
        calls.append("sqlite.connect")
        return original_sqlite_connect(*args, **kwargs)

    before = _profile_observation(profile, lease)
    monkeypatch.setattr(sqlite3, "connect", unexpected_sqlite_connect)
    if shadow is not None:
        monkeypatch.setattr(store, shadow, lambda *_args, **_kwargs: calls.append(shadow))
    result = qualification._model_usage_writer_dependency([store] * 5, profile=profile, required_routes=5)
    if shadow is None:
        assert result.state == "VERIFIED"
    else:
        assert result.reason_code == "PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED"
    assert calls == []
    assert lease._sqlite_connection_scopes == {}
    _assert_profile_unchanged(profile, lease, before)


def test_usage_writer_classmethod_alias_and_missing_lease_are_not_original_owner(runtime, monkeypatch):
    profile, lease, _bootstrap, _body, _resources, _policy, _probes = runtime
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    before = _profile_observation(profile, lease)
    calls = []
    monkeypatch.setattr(sqlite3, "connect", lambda *_args, **_kwargs: calls.append("sqlite.connect"))
    with monkeypatch.context() as changed:
        # Even a genuine class-bound alias is an instance shadow, rather than
        # the unmodified original descriptor on the owner type.
        changed.setattr(store, "_verify_integrity", BudgetStore._verify_integrity)
        result = qualification._model_usage_writer_dependency([store] * 5, profile=profile, required_routes=5)
        assert result.reason_code == "PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED"
    with monkeypatch.context() as changed:
        changed.setattr(store, "_profile_lease", None)
        result = qualification._model_usage_writer_dependency([store] * 5, profile=profile, required_routes=5)
        assert result.reason_code == "PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED"
    assert calls == []
    assert lease._sqlite_connection_scopes == {}
    _assert_profile_unchanged(profile, lease, before)


def test_usage_writer_requires_all_routes_to_share_original_owner(runtime):
    profile, _lease, _bootstrap, _body, _resources, _policy, _probes = runtime
    first = object.__new__(BudgetStore)
    first.path = profile / "model-budget.sqlite3"
    second = object.__new__(BudgetStore)
    second.path = first.path
    for stores in ([first] * 4, [first] * 4 + [second]):
        result = qualification._model_usage_writer_dependency(stores, profile=profile, required_routes=5)
        assert result.reason_code == "PAPER_CONFIG6_MODEL_USAGE_WRITER_NOT_QUALIFIED"


def test_public_capacity_dto_and_replaced_callable_are_not_owner_qualification(runtime, monkeypatch):
    """Conditional SOURCE metadata counterexample, not a normal runtime owner."""
    from aq_next.persistence.ledger import ClockReading
    from aq_next.research.team_factory import PaperTeamRunnerFactory
    from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry

    _profile, _lease, _bootstrap, body, resources, _policy, _probes = runtime
    copied = copy.deepcopy(body)
    for role in copied["team_role_routes"]:
        route = role["primary"]
        route["capacity"]["capacity_basis"] = {
            "kind": "TRUSTED_CATALOG", "source_ref": "CONTROLLED_UNISSUED_CATALOG",
            "observed_at": "2026-10-04T09:00:00+08:00",
        }
        route["capacity"]["token_count_method"] = {
            "method_id": "CONTROLLED_UNISSUED_COUNTER", "source_ref": "CONTROLLED_PUBLIC_METADATA_ONLY",
        }
    factory = object.__new__(PaperTeamRunnerFactory)
    factory._route_clients = {}
    owner = resources._runtime_qualification_owner
    monkeypatch.setitem(owner._resource_bindings, "research_team_runner_factory", factory)
    at = datetime.fromisoformat("2026-10-05T10:00:00+08:00")
    calls = []
    observations = []
    for arbitrary_result in (0, 1):
        def arbitrary_counter(_wire, value=arbitrary_result):
            calls.append(value)
            return value

        unique = {digest(role["primary"]): role["primary"] for role in copied["team_role_routes"]}
        factory._capacity_registry = TrustedCapacityRegistry([
            CapacityQualification.for_bound_route(route, arbitrary_counter)
            for route in unique.values()
        ])
        rows = owner._route_dependencies(copied, ClockReading(at, at, "CONTROLLED_CAPACITY_CHECK_ONLY"))
        capacities = [row for row in rows if row.key.endswith(".capacity")]
        assert len(capacities) == 5
        observations.append({"counter_return": arbitrary_result, "dependencies": [row.as_dict() for row in capacities]})
    (_profile.parent / "capacity-authority-observation.json").write_text(json.dumps({
        "classification": "IMPLEMENTATION_VALIDATION/CONTROLLED_CONDITIONAL_METADATA",
        "observations": observations, "counter_calls": calls, "production_qualified": False,
    }, indent=2) + "\n", encoding="utf-8")
    assert all(row["state"] == "NOT_READY" and row["reason_code"] == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
               for observation in observations for row in observation["dependencies"]), observations
    assert calls == []


def test_model_grant_revocation_is_reported_without_cumulative_quota_gate(runtime):
    profile, lease, _bootstrap, body, _resources, _policy, _probes = runtime
    before = _inspect(runtime)
    assert all(row.state == "VERIFIED" for row in before.dependencies if row.key.endswith(".grant"))
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    store.revoke_grant(body["model_grant_id"])
    report = _inspect(runtime)
    grants = [row for row in report.dependencies if row.key.endswith(".grant")]
    assert len(grants) == 5
    assert all(row.reason_code == "PAPER_MODEL_GRANT_REVOKED" for row in grants)
    assert "MODEL_BUDGET_EXHAUSTED" not in report.reason_codes


def test_uncheckpointed_grant_state_is_unknown(runtime):
    profile, lease, _bootstrap, _body, _resources, _policy, _probes = runtime
    connection = sqlite3.connect(profile / "model-budget.sqlite3", isolation_level=None)
    try:
        with lease.commit_operation():
            lease.assert_store_path(profile / "model-budget.sqlite3")
            assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("UPDATE budget_grants SET active=0")
            connection.commit()
        report = _inspect(runtime)
        assert all(row.reason_code == "PAPER_MODEL_GRANT_STATE_UNKNOWN" for row in report.dependencies if row.key.endswith(".grant"))
    finally:
        connection.close()


def test_readonly_diagnostics_can_run_inside_original_ledger_write_transaction(runtime, monkeypatch):
    profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease
    )
    before = _profile_observation(profile, lease)

    def forbidden_writer(*_args, **_kwargs):
        raise AssertionError("qualification must not construct a Ledger writer")

    monkeypatch.setattr(PaperLedgerStore, "__init__", forbidden_writer)
    with ledger._transaction() as connection:
        connection.execute("UPDATE state SET body=body WHERE id=1")
        report = resources.inspect_runtime_qualification(profile_lease=lease, execution_policy=policy)
        assert next(row for row in report.dependencies if row.key == "execution_policy").state == "VERIFIED"
    _assert_profile_unchanged(profile, lease, before)


def test_direct_and_forged_capabilities_are_rejected(runtime):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    with pytest.raises(qualification.PaperRuntimeQualificationError) as constructor:
        qualification.PaperRuntimeQualifiedCapability(
            owner=object(), lease=lease, generation=1,
            binding_digest="0" * 64, evidence_digest="0" * 64, _token=object(),
        )
    assert constructor.value.code == "PAPER_RUNTIME_QUALIFICATION_CAPABILITY_PRIVATE"
    forged = object.__new__(qualification.PaperRuntimeQualifiedCapability)
    with pytest.raises(resources_module.PaperRuntimeResourceError) as rejected:
        resources.revalidate_runtime_qualification(forged, profile_lease=lease, execution_policy=policy)
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_CAPABILITY_NOT_ISSUED"


def test_controlled_collector_cannot_publish_without_five_role_receipt(runtime, monkeypatch):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    owner, _rows = _controlled_collector(monkeypatch, runtime)
    before_generation = owner._generation
    diagnostic = _inspect(runtime)
    assert diagnostic.state == "READY_FOR_PUBLICATION"
    assert diagnostic.reason_codes == ()
    assert owner._inference_qualification._receipt is None
    assert owner._published is None
    with pytest.raises(resources_module.PaperRuntimeResourceError) as rejected:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_INFERENCE_RECEIPT_INVALID"
    assert rejected.value.report.state == "READY_FOR_PUBLICATION"
    assert owner._generation == before_generation
    assert owner._published is None
    assert owner._inference_qualification._receipt is None
    with pytest.raises(resources_module.PaperRuntimeResourceError) as unissued:
        resources.revalidate_runtime_qualification(object(), profile_lease=lease, execution_policy=policy)
    assert unissued.value.code == "PAPER_RUNTIME_QUALIFICATION_CAPABILITY_NOT_ISSUED"


def test_controlled_dependency_failure_stays_not_ready_without_inference_receipt(runtime, monkeypatch):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    owner, rows = _controlled_collector(monkeypatch, runtime)
    prior_generation = owner._generation
    with pytest.raises(resources_module.PaperRuntimeResourceError) as unqualified:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert unqualified.value.code == "PAPER_RUNTIME_QUALIFICATION_INFERENCE_RECEIPT_INVALID"
    assert owner._published is None
    assert owner._inference_qualification._receipt is None
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: rows + (qualification._missing("market.pit", "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED"),))
    report = _inspect(runtime)
    assert report.state == "NOT_READY"
    assert "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED" in report.reason_codes
    with pytest.raises(resources_module.PaperRuntimeResourceError) as failed:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert failed.value.code == "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED"
    assert failed.value.report.state == "NOT_READY"
    assert owner._generation == prior_generation
    assert owner._published is None
    assert owner._inference_qualification._receipt is None


def test_controlled_evidence_change_cannot_silently_issue_without_receipt(runtime, monkeypatch):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    owner, rows = _controlled_collector(monkeypatch, runtime)
    before_generation = owner._generation
    before = _inspect(runtime)
    before_evidence = digest([row.as_dict() for row in before.dependencies])
    with pytest.raises(resources_module.PaperRuntimeResourceError) as rejected:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_INFERENCE_RECEIPT_INVALID"
    assert owner._published is None
    assert owner._inference_qualification._receipt is None
    updated = rows[:-1] + (qualification._verified("controlled.fixture", {"scope": "CHANGED_SOURCE_IDENTITY"}),)
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: updated)
    after = _inspect(runtime)
    assert digest([row.as_dict() for row in after.dependencies]) != before_evidence
    assert after.state == "READY_FOR_PUBLICATION"
    with pytest.raises(resources_module.PaperRuntimeResourceError) as changed:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert changed.value.code == "PAPER_RUNTIME_QUALIFICATION_INFERENCE_RECEIPT_INVALID"
    assert changed.value.report.state == "READY_FOR_PUBLICATION"
    assert owner._generation == before_generation
    assert owner._published is None
    assert owner._inference_qualification._receipt is None


def test_controlled_close_retires_owner_without_receipt_capability(runtime, monkeypatch):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    owner, _rows = _controlled_collector(monkeypatch, runtime)
    with pytest.raises(resources_module.PaperRuntimeResourceError) as unqualified:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert unqualified.value.code == "PAPER_RUNTIME_QUALIFICATION_INFERENCE_RECEIPT_INVALID"
    assert owner._published is None
    assert owner._inference_qualification._receipt is None
    resources.close()
    assert owner._published is None
    assert owner._retired is True
    assert owner._inference_qualification._receipt is None
    with pytest.raises(resources_module.PaperRuntimeResourceError) as closed:
        resources.revalidate_runtime_qualification(object(), profile_lease=lease, execution_policy=policy)
    assert closed.value.code == "PAPER_RUNTIME_QUALIFICATION_CAPABILITY_NOT_ISSUED"
    with pytest.raises(resources_module.PaperRuntimeResourceError) as republish:
        resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
    assert republish.value.code == "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CLOSED"


def test_concurrent_revocation_during_collection_cannot_publish(runtime, monkeypatch):
    _profile, lease, _bootstrap, _body, resources, policy, _probes = runtime
    owner, rows = _controlled_collector(monkeypatch, runtime)
    entered = Event()
    released = Event()
    outcome = []

    def delayed(**_kwargs):
        entered.set()
        assert released.wait(2)
        return rows

    monkeypatch.setattr(owner, "_collect", delayed)

    def publish():
        try:
            resources.qualify_runtime(profile_lease=lease, execution_policy=policy)
        except resources_module.PaperRuntimeResourceError as exc:
            outcome.append(exc.code)

    thread = Thread(target=publish)
    thread.start()
    assert entered.wait(2)
    resources.revoke_runtime_qualification()
    released.set()
    thread.join(2)
    assert not thread.is_alive()
    assert outcome == ["PAPER_RUNTIME_QUALIFICATION_GENERATION_CHANGED"]
    assert owner._published is None
