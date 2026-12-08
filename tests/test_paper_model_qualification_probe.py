"""Focused SOURCE checks for the Config/6 first-inference qualification seam.

Every profile is temporary and isolated. These tests do not create a source,
capacity, phase, or TEST capability and never contact a model/data service.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from threading import RLock, Thread

import pytest

import aq_next._paper_model_qualification as model_qualification_module
import aq_next.paper_runtime_resources as resources_module
import aq_next.paper_runtime_qualification as qualification_module
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SourceOrigin
from aq_next.persistence.ledger import ClockReading, LedgerError, canonical
from aq_next.paper_runtime_resources import WindowsNtpClock
from aq_next.paper_session import PaperSessionStore
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.runtime import ApplicationRuntimeError
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team_binding import build_team_binding

from test_paper_application_config6_static_open import _make_account, _profile_observation
from test_runtime_chain import _snapshot_bytes
from test_team_binding_records_v2 import _request_and_preflight, _start_v2
from test_team_role_router import _binding as _controlled_binding


@pytest.fixture
def opened_config6(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(tmp_path, monkeypatch, "model-qualification-probe")
    bootstrap.open_paper_application(command_key="model-qualification-open")
    bootstrap.bind_execution_policy(command_key="model-qualification-bind")
    app = bootstrap.paper_application
    app._scheduler_stop.set()
    app._scheduler_wake.set()
    app._research_stop.set()
    app._research_wake.set()
    for worker in (app._scheduler_thread, app._research_thread):
        if worker is not None:
            worker.join(2)
            assert not worker.is_alive()
    yield profile, lease, bootstrap, body
    bootstrap.close()
    lease.close()


@pytest.fixture
def opened_unbound_config6(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "model-qualification-unbound",
    )
    bootstrap.open_paper_application(command_key="model-qualification-unbound-open")
    app = bootstrap.paper_application
    app._scheduler_stop.set()
    app._scheduler_wake.set()
    app._research_stop.set()
    app._research_wake.set()
    for worker in (app._scheduler_thread, app._research_thread):
        if worker is not None:
            worker.join(2)
            assert not worker.is_alive()
    yield profile, lease, bootstrap, body
    bootstrap.close()
    lease.close()


def _bind_read_only_observed_resolver(
    resources, runtime, monkeypatch, *, resolver_calls, rights_calls, with_issuer=False,
):
    """Install a bound resolver with no complete original-universe evidence."""
    market_owner = object.__new__(ObservedPaperMarketData)
    market_owner._runtime = runtime

    def forbidden_snapshot(*_args, **_kwargs):
        resolver_calls.append("snapshot")
        raise AssertionError("qualification reached the resolver before source rights")

    # Preserve the exact owner type/runtime identity while making any accidental
    # snapshot call visible in this isolated fixture.
    original_snapshot = ObservedPaperMarketData.snapshot
    monkeypatch.setattr(ObservedPaperMarketData, "snapshot", forbidden_snapshot)
    resolver = market_owner.snapshot
    # This owner has no original symbols or catalog binding. Its shape cannot
    # qualify a complete source scope or issue source rights.
    if with_issuer:
        def issue_rights(**_kwargs):
            rights_calls.append("issue")
            return None

        market_owner.issue_qualification_source_rights = issue_rights
    resources.snapshot_resolver = resolver
    resources._runtime_qualification_owner._resource_bindings["snapshot_resolver"] = resolver
    return market_owner, original_snapshot


def _verified_preflight_rows(body):
    keys = {
        "configuration", "profile_lease", "resources", "account.authority",
        "execution_policy", "trusted_clock", "model.usage_store", "research.scope",
    }
    for role in body["team_role_routes"]:
        for index, _route in enumerate((role["primary"], *role["fallbacks"])):
            suffix = ".primary" if index == 0 else f".fallback{index}"
            prefix = "model.route." + role["role_id"] + suffix
            keys.update({prefix + ".client", prefix + ".grant", prefix + ".capacity"})
    for phase in body["execution_bundle"]["policy_manifest"]["phase_execution"]["phases"]:
        keys.add("execution.phase." + phase["phase_id"])
    return tuple(qualification_module._verified(key, {"scope": "CONTROLLED_GATE_TEST"}) for key in sorted(keys))


def test_config6_cold_open_uses_verified_team_identity_without_upgrading_readiness(
    opened_config6, tmp_path,
):
    _profile, lease, bootstrap, body = opened_config6
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    assert app._profile_manifest is None
    identity = app._safe15_identity()
    from aq_next.research.team_runtime import trusted_runtime_identity

    assert identity["profile_id"] == trusted_runtime_identity(
        app._runtime._session_metadata
    )["profile_id"]
    assert identity["account_configuration_digest"] == body["digest"]
    foreign_profile = tmp_path / "foreign-profile"
    foreign_profile.mkdir()
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    foreign_lease = ProfileLease.acquire(foreign_profile)
    try:
        with pytest.raises(ValueError, match="PAPER_INFERENCE_QUALIFICATION_PROFILE_INVALID"):
            model_qualification_module._trusted_profile_id(
                app, foreign_lease,
                expected_configuration_digest=body["digest"],
            )
    finally:
        foreign_lease.close()

    healthy_profile_id = model_qualification_module._trusted_profile_id(
        app, lease, expected_configuration_digest=body["digest"],
    )
    assert healthy_profile_id == identity["profile_id"]

    if os.name == "nt":
        from aq_next.persistence import profile_lease as profile_lease_module

        original_metadata = profile_lease_module._windows_file_metadata
        namespace_handle = lease._namespace_handle
        assert type(namespace_handle) is int and namespace_handle >= 0
        observed_native_identity = []

        def report_mismatched_namespace_identity(handle):
            metadata = original_metadata(handle)
            if handle != namespace_handle:
                return metadata
            real_identity = metadata[0]
            injected_identity = (real_identity[0] ^ 1, real_identity[1])
            observed_native_identity.append((real_identity, injected_identity))
            return (injected_identity, *metadata[1:])

        # Read real metadata from the pinned native directory handle, then inject
        # one mismatched identity response at this low-level seam. This tests the
        # production assert_owner branch without replacing the filesystem object.
        with pytest.MonkeyPatch.context() as native_identity_patch:
            native_identity_patch.setattr(
                profile_lease_module, "_windows_file_metadata",
                report_mismatched_namespace_identity,
            )
            with pytest.raises(ProfileLeaseError, match="PROFILE_PATH_UNTRUSTED"):
                model_qualification_module._trusted_profile_id(
                    app, lease, expected_configuration_digest=body["digest"],
                )
        assert len(observed_native_identity) == 1
        real_identity, injected_identity = observed_native_identity[0]
        assert real_identity != injected_identity
        assert profile_lease_module._windows_file_metadata is original_metadata
    else:
        original_root_identity = lease._root_identity
        lease._root_identity = (original_root_identity[0] + 1, original_root_identity[1])
        try:
            with pytest.raises(ProfileLeaseError, match="PROFILE_PATH_UNTRUSTED"):
                model_qualification_module._trusted_profile_id(
                    app, lease, expected_configuration_digest=body["digest"],
                )
        finally:
            lease._root_identity = original_root_identity

    # Both platform branches must leave the original healthy lease usable.
    assert model_qualification_module._trusted_profile_id(
        app, lease, expected_configuration_digest=body["digest"],
    ) == identity["profile_id"]

    original_account_digest = app._account_configuration_digest
    app._account_configuration_digest = "0" * 64
    try:
        with pytest.raises(LedgerError, match="CONFIG_CHANGED"):
            model_qualification_module._trusted_profile_id(
                app, lease, expected_configuration_digest=body["digest"],
            )
    finally:
        app._account_configuration_digest = original_account_digest

    runtime_metadata = app._runtime._session_metadata
    app._runtime._session_metadata = dict(
        runtime_metadata, session_id=runtime_metadata["session_id"] + "-foreign",
    )
    try:
        with pytest.raises(LedgerError, match="CONFIG_CHANGED"):
            model_qualification_module._trusted_profile_id(
                app, lease, expected_configuration_digest=body["digest"],
            )
    finally:
        app._runtime._session_metadata = runtime_metadata

    report = resources.inspect_runtime_qualification(
        profile_lease=lease, execution_policy=app.spec.policy,
    )
    assert report.state == "NOT_READY"
    assert "PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED" in report.reason_codes
    assert resources._runtime_qualification_owner._published is None


def test_q6_probe_scope_binds_the_full_original_universe_without_sampling_or_transport(
    opened_config6, monkeypatch,
):
    profile, lease, bootstrap, body = opened_config6
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    market_owner = resources.snapshot_resolver.__self__
    assert type(market_owner) is ObservedPaperMarketData
    assert market_owner.is_bound_to_runtime(app._runtime) is True
    assert market_owner.provider is None

    clock_calls = []
    clock = resources.ledger_clock
    clock_type = type(clock)
    original_clock_call = clock_type.__call__

    def tracked_clock_call(owner):
        if owner is clock:
            clock_calls.append("clock_call")
        return original_clock_call(owner)

    monkeypatch.setattr(clock_type, "__call__", tracked_clock_call)
    from aq_next.paper_runtime_resources import PaperRuntimeResources

    before = _profile_observation(profile, lease)
    scope = PaperRuntimeResources.model_qualification_probe_scope(
        resources, application=app, profile_lease=lease,
        execution_policy=app.spec.policy,
    )
    after = _profile_observation(profile, lease)
    assert scope.symbols == tuple(market_owner.symbols) == tuple(body["symbols"])
    assert "universe_mode" not in body
    assert scope.universe_mode == "SELF_SELECTED"
    assert scope.catalog_digest is None
    assert scope.probe_symbol in scope.symbols
    assert len(scope.symbols) == len(set(scope.symbols))
    assert scope.configuration_digest == body["digest"]
    assert len(scope.qualified_scope_digest) == 64
    assert clock_calls == []
    assert market_owner.provider is None
    assert after == before


def test_q6_empty_source_rights_issuers_fail_before_snapshot_or_model_transport(
    opened_config6, monkeypatch,
):
    from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
    from aq_next.providers.budgeted import BudgetedModelClient
    from aq_next.research.team import ResearchTeamRunner
    from aq_next.research.team_factory import PaperTeamRunnerFactory

    profile, lease, bootstrap, body = opened_config6
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    market_owner = resources.snapshot_resolver.__self__
    inference_owner = resources._runtime_qualification_owner._inference_qualification
    calls = {
        "pit_issue": 0, "news_issue": 0, "resolver": 0, "provider_factory": 0,
        "clock": 0, "snapshot_verify": 0, "probe_prepare": 0,
        "team_context": 0, "news_evidence": 0, "team_factory": 0,
        "team_run": 0, "model_dispatch": 0, "model_transport": 0,
    }

    def tracked(_owner, key, original):
        def call(*args, **kwargs):
            calls[key] += 1
            return original(*args, **kwargs)
        return call

    original_snapshot = ObservedPaperMarketData.snapshot

    def tracked_snapshot(owner, *args, **kwargs):
        calls["resolver"] += 1
        return original_snapshot(owner, *args, **kwargs)

    # Keep the exact original owner/function shape so the test reaches the
    # real empty-catalog decision. Any accidental snapshot call is counted
    # and then fails at the controlled forbidden provider factory below.
    monkeypatch.setattr(ObservedPaperMarketData, "snapshot", tracked_snapshot)
    resources.snapshot_resolver = market_owner.snapshot
    resources._runtime_qualification_owner._resource_bindings["snapshot_resolver"] = (
        resources.snapshot_resolver
    )

    original_pit_issue = ObservedPaperMarketData.issue_qualification_source_rights
    monkeypatch.setattr(
        ObservedPaperMarketData, "issue_qualification_source_rights",
        tracked(None, "pit_issue", original_pit_issue),
    )
    news_registry = resources.equity_disclosure_registry
    original_news_issue = EquityDisclosureProviderRegistry.issue_static_model_qualification_rights
    monkeypatch.setattr(
        EquityDisclosureProviderRegistry, "issue_static_model_qualification_rights",
        tracked(None, "news_issue", original_news_issue),
    )

    runtime = app._runtime
    for name, key in (
        ("_verify_issued_snapshot", "snapshot_verify"),
        ("prepare_qualification_probe_inputs", "probe_prepare"),
        ("_prepare_team_v2_context", "team_context"),
        ("_append_formal_news_evidence", "news_evidence"),
    ):
        original = getattr(runtime, name)
        monkeypatch.setattr(runtime, name, tracked(runtime, key, original))

    clock = resources.ledger_clock
    clock_type = type(clock)
    original_clock_call = clock_type.__call__

    def tracked_clock_call(owner):
        if owner is clock:
            calls["clock"] += 1
        return original_clock_call(owner)

    monkeypatch.setattr(clock_type, "__call__", tracked_clock_call)
    original_team_prepare = PaperTeamRunnerFactory.prepare
    monkeypatch.setattr(
        PaperTeamRunnerFactory, "prepare",
        tracked(None, "team_factory", original_team_prepare),
    )
    original_team_run = ResearchTeamRunner.run
    monkeypatch.setattr(
        ResearchTeamRunner, "run", tracked(None, "team_run", original_team_run),
    )
    original_model_complete = BudgetedModelClient.complete

    def tracked_model_complete(self, *args, **kwargs):
        calls["model_dispatch"] += 1
        return original_model_complete(self, *args, **kwargs)

    monkeypatch.setattr(BudgetedModelClient, "complete", tracked_model_complete)
    original_model_transport = BudgetedModelClient._execute_prepared

    def tracked_model_transport(self, *args, **kwargs):
        calls["model_transport"] += 1
        return original_model_transport(self, *args, **kwargs)

    monkeypatch.setattr(BudgetedModelClient, "_execute_prepared", tracked_model_transport)

    def forbidden_provider_factory():
        calls["provider_factory"] += 1
        raise AssertionError("the missing-rights path reached a provider factory")

    market_owner._provider_factories = (forbidden_provider_factory,)
    # Synthetic non-inference rows only let this CONTROLLED test reach the
    # real empty source-owner gate. They cannot issue rights, permits or a
    # production qualification receipt.
    monkeypatch.setattr(
        resources._runtime_qualification_owner, "_collect",
        lambda **_kwargs: _verified_preflight_rows(body),
    )
    before = _profile_observation(profile, lease)
    report = inference_owner.qualify(
        resources=resources, application=app, profile_lease=lease,
        execution_policy=app.spec.policy, command_key="q6-empty-source-rights",
    )
    after = _profile_observation(profile, lease)
    assert report.state == "NOT_READY"
    assert report.reason_codes == (
        "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY",
        "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY",
    )
    assert inference_owner._source_rights == {}
    assert calls == {
        "pit_issue": 1, "news_issue": 1, "resolver": 0, "provider_factory": 0,
        "clock": 0, "snapshot_verify": 0, "probe_prepare": 0,
        "team_context": 0, "news_evidence": 0, "team_factory": 0,
        "team_run": 0, "model_dispatch": 0, "model_transport": 0,
    }
    assert inference_owner._active_permit is None
    assert inference_owner._receipt is None
    assert after == before
    assert market_owner.provider is None


def test_policy_bind_refreshes_only_original_session_binding_cache_and_replays_receipt(
    opened_unbound_config6,
):
    _profile, lease, bootstrap, body = opened_unbound_config6
    app = bootstrap.paper_application
    runtime = app._runtime
    store = runtime._session_store
    before_state = runtime._ledger.snapshot()
    prior_metadata = runtime._session_metadata
    verified_prior = store.verify_context(
        ledger_state=before_state,
        strategy_version=app.spec.strategy_version,
        jobs_path=runtime._coordinator.jobs_path,
    )
    assert verified_prior == prior_metadata
    assert store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key="model-qualification-policy-bind",
    ) is None

    result = bootstrap.bind_execution_policy(command_key="model-qualification-policy-bind")
    after_state = runtime._ledger.snapshot()
    refreshed = runtime._session_metadata
    verified_after = store.verify_context(
        ledger_state=after_state,
        strategy_version=app.spec.strategy_version,
        jobs_path=runtime._coordinator.jobs_path,
    )
    receipt = store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key="model-qualification-policy-bind",
    )
    assert result["status"] == "BOUND"
    assert refreshed is not prior_metadata
    assert refreshed == verified_after
    changed_fields = {
        key for key in prior_metadata
        if prior_metadata[key] != refreshed[key]
    }
    assert changed_fields <= {"ledger_binding_hash", "binding_hash"}
    assert refreshed["initial_ledger_version"] == prior_metadata["initial_ledger_version"]
    assert refreshed["initial_ledger_state_hash"] == prior_metadata["initial_ledger_state_hash"]
    assert refreshed["jobs_binding_token"] == prior_metadata["jobs_binding_token"]
    assert refreshed["broker_capability"] is False
    assert refreshed["live_capability"] is False
    assert receipt == {
        "status": "BOUND",
        "version": result["version"],
        "policy_id": body["policy_id"],
        "calendar_id": body["calendar_id"],
    }

    before_financial_projection = dict(before_state)
    after_financial_projection = dict(after_state)
    for key in ("version", "policy_bindings", "calendar_bindings"):
        before_financial_projection.pop(key, None)
        after_financial_projection.pop(key, None)
    assert before_financial_projection == after_financial_projection
    assert runtime._ledger.snapshot()["new_enabled"] == before_state["new_enabled"]
    assert runtime._ledger.snapshot()["orders"] == before_state["orders"] == {}

    identity = app._safe15_identity()
    from aq_next.research.team_runtime import trusted_runtime_identity

    assert identity["profile_id"] == trusted_runtime_identity(refreshed)["profile_id"]
    task = ResearchTask(
        task_id="policy-bind-session-check",
        snapshot_id="snapshot-not-dispatched",
        strategy_version=app.spec.strategy_version,
        instrument_ids=(),
        evidence_refs=(),
        created_at="2026-10-06T00:00:00+00:00",
        expires_at="2026-10-06T00:01:00+00:00",
        data_origin="OBSERVED_FREE",
        decision_schema_version=2,
    )
    runtime._team_runner_factory = object()
    runtime._team_record_store = object()
    with pytest.raises(ApplicationRuntimeError) as expected_later_gate:
        runtime._prepare_team_v2_context(task, {}, ())
    assert expected_later_gate.value.code not in {
        "TEAM_RUNTIME_SESSION_REQUIRED",
        "TEAM_RUNTIME_SESSION_INVALID",
        "TEAM_RUNTIME_SESSION_CHANGED",
    }

    state_before_replay = runtime._ledger.snapshot()
    replay = bootstrap.bind_execution_policy(command_key="model-qualification-policy-bind")
    assert replay["status"] == "BOUND"
    assert store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key="model-qualification-policy-bind",
    ) == receipt
    assert runtime._session_metadata == store.verify_context(
        ledger_state=runtime._ledger.snapshot(),
        strategy_version=app.spec.strategy_version,
        jobs_path=runtime._coordinator.jobs_path,
    )
    assert runtime._ledger.snapshot() == state_before_replay


def test_policy_bind_cache_sync_rejects_foreign_lease_cloned_cache_and_metadata_drift(
    opened_config6, tmp_path, monkeypatch,
):
    _profile, lease, bootstrap, body = opened_config6
    app = bootstrap.paper_application
    runtime = app._runtime
    store = runtime._session_store
    prior = runtime._session_metadata
    state = runtime._ledger.snapshot()
    receipt = store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key="model-qualification-bind",
    )
    arguments = {
        "prior_ledger_state": state,
        "control_key": "model-qualification-bind",
        "control_receipt": receipt,
        "policy_id": body["policy_id"],
        "policy_binding": canonical(app.spec.policy.manifest()),
        "calendar_id": body["calendar_id"],
        "calendar_days": tuple(app.spec.calendar_days),
    }
    from aq_next.persistence.profile_lease import ProfileLease

    foreign_root = tmp_path / "foreign-session-owner"
    foreign_root.mkdir()
    foreign_lease = ProfileLease.acquire(foreign_root)
    try:
        with pytest.raises(ApplicationRuntimeError) as wrong_owner:
            runtime._synchronize_session_metadata_after_policy_binding(
                profile_lease=foreign_lease, prior_metadata=prior, **arguments,
            )
        assert wrong_owner.value.code == "PAPER_SESSION_BINDING_SYNC_OWNER_MISMATCH"

        alternate_session = PaperSessionStore(
            _profile, profile_lease=lease, configuration_digest=body["digest"],
        )
        runtime._session_store = alternate_session
        try:
            with pytest.raises(ApplicationRuntimeError) as wrong_session:
                runtime._synchronize_session_metadata_after_policy_binding(
                    profile_lease=lease, prior_metadata=prior, **arguments,
                )
            assert wrong_session.value.code == "PAPER_SESSION_BINDING_SYNC_OWNER_MISMATCH"
        finally:
            runtime._session_store = store

        with pytest.raises(ApplicationRuntimeError) as copied_cache:
            runtime._synchronize_session_metadata_after_policy_binding(
                profile_lease=lease, prior_metadata=dict(prior), **arguments,
            )
        assert copied_cache.value.code == "PAPER_SESSION_BINDING_SYNC_INPUT_INVALID"

        original_verify = store.verify_context

        def changed_non_binding_metadata(**kwargs):
            verified = original_verify(**kwargs)
            verified["initial_ledger_state_hash"] = "0" * 64
            return verified

        monkeypatch.setattr(store, "verify_context", changed_non_binding_metadata)
        cache_before = runtime._session_metadata
        with pytest.raises(ApplicationRuntimeError) as metadata_drift:
            runtime._synchronize_session_metadata_after_policy_binding(
                profile_lease=lease, prior_metadata=prior, **arguments,
            )
        assert metadata_drift.value.code == "PAPER_SESSION_BINDING_SYNC_METADATA_CHANGED"
        assert runtime._session_metadata is cache_before
    finally:
        foreign_lease.close()


def test_policy_bind_session_identity_is_consistent_after_same_account_reopen(
    tmp_path, monkeypatch,
):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "model-qualification-reopen",
    )
    try:
        bootstrap.open_paper_application(command_key="model-qualification-reopen-open")
        app = bootstrap.paper_application
        app._scheduler_stop.set()
        app._scheduler_wake.set()
        app._research_stop.set()
        app._research_wake.set()
        for worker in (app._scheduler_thread, app._research_thread):
            if worker is not None:
                worker.join(2)
                assert not worker.is_alive()
        account_id = app.spec.account_id
        bootstrap.bind_execution_policy(command_key="model-qualification-reopen-bind")
        assert app._safe15_identity()["account_configuration_digest"] == body["digest"]
        bootstrap.close()

        reopened = create_bootstrap_application(profile, lease)
        try:
            reopened.open_paper_application(command_key="model-qualification-reopen-again")
            reopened_app = reopened.paper_application
            reopened_app._scheduler_stop.set()
            reopened_app._scheduler_wake.set()
            reopened_app._research_stop.set()
            reopened_app._research_wake.set()
            for worker in (reopened_app._scheduler_thread, reopened_app._research_thread):
                if worker is not None:
                    worker.join(2)
                    assert not worker.is_alive()
            state = reopened_app._runtime._ledger.snapshot()
            session = reopened_app._runtime._session_store
            verified = session.verify_context(
                ledger_state=state,
                strategy_version=reopened_app.spec.strategy_version,
                jobs_path=reopened_app._runtime._coordinator.jobs_path,
            )
            assert reopened_app.spec.account_id == account_id
            assert reopened_app._runtime._session_metadata == verified
            assert reopened_app._safe15_identity()["account_configuration_digest"] == body["digest"]
            assert state["cash"] == "100000.00"
            assert state["orders"] == {}
            assert state["new_enabled"] is False
            assert reopened_app.status()["broker_capability"] is False
            assert reopened_app.status()["live_capability"] is False
        finally:
            reopened.close()
    finally:
        bootstrap.close()
        lease.close()


def test_status_is_read_only_and_does_not_issue_probe_source_rights(opened_config6, monkeypatch):
    _profile, lease, bootstrap, _body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    resolver_calls, rights_calls = [], []
    market_owner, _original = _bind_read_only_observed_resolver(
        resources, app._runtime, monkeypatch,
        resolver_calls=resolver_calls, rights_calls=rights_calls,
        with_issuer=True,
    )

    rows = resources.inspect_runtime_qualification(
        profile_lease=lease, execution_policy=app.spec.policy,
    )
    source_rows = {row.key: row for row in rows.dependencies}
    assert source_rows["market.pit.source_rights"].state == "NOT_READY"
    assert source_rows["market.pit.source_rights"].reason_code == "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED"
    assert source_rows["news.source_rights"].reason_code == "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
    assert rights_calls == []
    assert resolver_calls == []
    assert market_owner.is_bound_to_runtime(app._runtime)


def test_owner_start_stops_before_resolver_when_static_rights_issuer_is_missing(
    opened_config6, monkeypatch,
):
    _profile, lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    resolver_calls, rights_calls = [], []
    news_calls, team_prepares = [], []
    _bind_read_only_observed_resolver(
        resources, app._runtime, monkeypatch,
        resolver_calls=resolver_calls, rights_calls=rights_calls,
    )
    monkeypatch.setattr(
        app._runtime, "_append_formal_news_evidence",
        lambda *_args, **_kwargs: news_calls.append("news") or ({}, ()),
    )
    team_factory = resources.research_team_runner_factory
    if team_factory is not None:
        monkeypatch.setattr(
            team_factory, "prepare",
            lambda *_args, **_kwargs: team_prepares.append("prepare"),
        )
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: _verified_preflight_rows(body))
    monkeypatch.setattr(
        lifecycle, "_session_dependency",
        lambda _runtime: qualification_module._verified(
            "model.inference.session", {"scope": "CONTROLLED_EXISTING_SESSION"},
        ),
    )

    report = resources.qualify_model_inference(
        application=app, profile_lease=lease, execution_policy=app.spec.policy,
        command_key="model-qualification-rights-gate",
    )
    assert report.state == "NOT_READY"
    assert report.run_id is None
    assert report.reason_codes == (
        "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED",
        "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY",
    )
    assert resolver_calls == []
    assert rights_calls == []
    assert news_calls == []
    assert team_prepares == []
    assert app._runtime.read_ledger()["new_enabled"] is False
    assert app._runtime.read_ledger()["orders"] == {}


def test_missing_team_factory_keeps_route_capacity_not_ready(opened_config6):
    _profile, _lease, bootstrap, _body = opened_config6
    resources = bootstrap._paper_resources
    owner = resources._runtime_qualification_owner
    configuration = json.loads(owner._configuration_json)
    assert resources.research_team_runner_factory is None
    assert resources.research_team_readiness == "PAPER_MODEL_CONNECTION_NOT_READY"
    rows = owner._route_dependencies(configuration, None)
    capacities = [row for row in rows if row.key.endswith(".capacity")]
    assert capacities
    assert {row.state for row in capacities} == {"NOT_READY"}
    assert all(row.reason_code for row in capacities)


def test_fresh_role_probe_keeps_failure_code_and_prior_attempt_prevents_redispatch(
    opened_config6, monkeypatch,
):
    profile, _lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    lifecycle = resources._runtime_qualification_owner._inference_qualification
    bootstrap.control_paper_application(command_key="model-qualification-pause", action="PAUSE")
    command_key = "model-qualification-same-attempt"
    task_id = lifecycle._task_id(profile.resolve(), body["digest"], command_key)
    payload = dict(_controlled_binding())
    payload.pop("binding_hash")
    payload["task_id"] = task_id
    payload["run_id"] = "RUN-" + task_id
    binding = build_team_binding(payload)
    store = resources.research_team_record_store

    resolver_calls, preflight_calls = [], []
    _bind_read_only_observed_resolver(
        resources, app._runtime, monkeypatch, resolver_calls=resolver_calls, rights_calls=[],
    )

    def controlled_preflight(*_args, issue_rights=False, **_kwargs):
        preflight_calls.append(issue_rights)
        if issue_rights:
            return ()
        # Expose a durable attempt when the current probe fails a guard.
        # The fixture records the start without sending a provider request.
        store.put_binding(binding)
        request, _preflight = _request_and_preflight(binding)
        store.put_request(request)
        store.put_attempt_started_v2_once(_start_v2(binding, request))
        return ("PAPER_OPERATOR_INTERVENTION_PENDING",)

    monkeypatch.setattr(lifecycle, "_preflight", controlled_preflight)
    ledger_before = app._runtime.read_ledger()
    report = bootstrap.qualify_model_inference(command_key=command_key)
    replay = bootstrap.qualify_model_inference(command_key=command_key)

    for result in (report, replay):
        assert result["state"] == "UNKNOWN"
        assert result["task_id"] == task_id
        assert result["run_id"] == "RUN-" + task_id
        assert result["attempted_role_ids"] == ["market_analyst"]
    prior = "PAPER_INFERENCE_QUALIFICATION_PRIOR_ATTEMPT_INCOMPLETE"
    assert report["reason_codes"] == ["PAPER_OPERATOR_INTERVENTION_PENDING", prior]
    assert replay["reason_codes"] == [prior]
    assert preflight_calls == [True, False]
    assert resolver_calls == []
    assert app._runtime.read_ledger() == ledger_before


def test_runtime_prepare_helper_is_pure_and_requires_its_issued_snapshot(
    opened_config6, monkeypatch,
):
    profile, _lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    runtime = bootstrap.paper_application._runtime

    class ControlledClock:
        provider_id = "CONTROLLED_QUALIFICATION_HELPER"

        def commit_reading(self):
            at = datetime.fromisoformat("2026-10-05T09:00:00+08:00")
            return ClockReading(at, at, self.provider_id)

    controlled_clock = ControlledClock()
    runtime._ledger.clock = controlled_clock
    monkeypatch.setattr(resources_module, "WindowsNtpClock", ControlledClock)
    payload = _snapshot_bytes().replace(b"CN.SH.600519", b"CN.SH.600000").replace(
        b"600519.SH", b"600000.SH",
    )
    snapshot = runtime.import_snapshot(
        payload,
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=False,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    store = resources.research_team_record_store
    scheduler = bootstrap.paper_application._scheduler
    before = (
        runtime.read_ledger(), scheduler.status(),
        store.list_bindings(), store.list_runs(),
    )

    task, evidence, refs = runtime.prepare_qualification_probe_inputs(
        snapshot,
        task_id="qprobe-controlled-runtime-helper",
        symbols=(body["symbols"][0],),
        expires_at=datetime.fromisoformat("2026-10-05T09:15:00+08:00"),
    )

    assert task.task_id == "qprobe-controlled-runtime-helper"
    assert task.snapshot_id == runtime._snapshot_ref(snapshot)
    assert task.instrument_ids == ("CN.SH.600000",)
    assert set(refs) == set(task.evidence_refs)
    assert evidence["snapshot_hash"] == snapshot.content_hash
    after = (
        runtime.read_ledger(), scheduler.status(),
        store.list_bindings(), store.list_runs(),
    )
    assert after == before
    assert profile in snapshot.stored_path.parents


def test_config6_bootstrap_does_not_fall_back_to_single_client_probe(opened_config6, monkeypatch):
    _profile, _lease, bootstrap, _body = opened_config6
    calls = []
    monkeypatch.setattr(bootstrap._paper_resources, "ensure_model_ready", lambda: calls.append("legacy"))
    result = bootstrap.start_paper_application(command_key="model-qualification-no-legacy-fallback")
    assert result["status"] == "NOT_READY"
    assert "runtime_qualification" in result["steps"]
    assert result["steps"]["runtime_qualification"]["inference_probe"]["state"] == "NOT_READY"
    assert calls == []


def _synthetic_clock_owner(binding_id=resources_module.PAPER_DEFAULT_CLOCK_BINDING_ID):
    """CONTROLLED clock owner with no network sampling or production grant."""
    source = resources_module._resolve_clock_source(binding_id)
    clock = object.__new__(resources_module.WindowsNtpClock)
    clock._source = source
    clock._lock = RLock()
    clock._calibration_generation = 1
    clock._monotonic = lambda: 100.0
    clock._sampled_at_monotonic = 100.0
    clock._sampled_at_utc = datetime(2026, 10, 5, 8, 0, tzinfo=timezone.utc)
    clock._last_error = None
    clock._retry_after = 0.0
    clock._alignment_floor = None
    clock._MAX_SAMPLE_AGE_SECONDS = 60.0
    owner = type("ControlledClockQualificationOwner", (), {})()
    owner._resource_bindings = {"ledger_clock": clock}
    owner._clock_floor = None
    owner._lock = RLock()
    resources = type("ControlledClockResources", (), {})()
    resources.ledger_clock = clock
    return owner, resources, clock


@pytest.fixture
def formal_probe_clock(opened_config6, monkeypatch):
    from types import SimpleNamespace

    _profile, lease, bootstrap, body = opened_config6
    app = bootstrap.paper_application
    runtime = app._runtime
    resources = bootstrap._paper_resources
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    bootstrap.control_paper_application(command_key="formal-clock-pause", action="PAUSE")
    monkeypatch.setattr(resources_module, "WindowsNtpClock", WindowsNtpClock)
    _owner, _resources, clock = _synthetic_clock_owner(body["clock_binding_id"])
    monkeypatch.setattr(resources, "ledger_clock", clock)
    monkeypatch.setitem(owner._resource_bindings, "ledger_clock", clock)
    monkeypatch.setattr(runtime._ledger, "clock", clock)
    snapshot = runtime.import_snapshot(
        _snapshot_bytes().replace(b"CN.SH.600519", b"CN.SH.600000").replace(b"600519.SH", b"600000.SH"),
        cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=False, source_origin=SourceOrigin.OBSERVED_FREE,
    )
    task, evidence, _refs = runtime.prepare_qualification_probe_inputs(
        snapshot, task_id="qprobe-formal-clock", symbols=(body["symbols"][0],),
        expires_at=clock._sampled_at_utc + timedelta(seconds=120),
    )
    gate, epoch = lifecycle._control_state(app)
    permit = lifecycle._issue_permit(
        owner=owner, resources=resources, application=app, profile_lease=lease,
        task=task, snapshot=snapshot, evidence=evidence, control_gate=gate, control_epoch=epoch,
    )
    payload = dict(_controlled_binding())
    payload.pop("binding_hash")
    payload.update(
        task_id=task.task_id, run_id=permit._run_id, snapshot_id=task.snapshot_id,
        snapshot_hash=permit._snapshot_hash, evidence_digest=permit._evidence_digest,
        account_id=body["account_id"], profile_id=permit._profile_id,
        preset_digest=body["digest"], strategy_version=task.strategy_version,
        created_at=task.created_at, expires_at=task.expires_at,
        usage_grant={
            "grant_id": body["model_grant_id"], "version": body["model_grant_version"],
            "account_id": body["model_account_id"],
        },
    )
    routes = {role["role_id"]: role for role in body["team_role_routes"]}
    for role in payload["roles"]:
        route = routes[role["role_id"]]
        role.update(primary=route["primary"], fallbacks=route["fallbacks"])
    binding = build_team_binding(payload)
    store = resources.research_team_record_store
    store.put_binding(binding)
    lifecycle._bind_prepared_context(
        permit, context=SimpleNamespace(record_store=store), task=task,
        binding=binding, snapshot=snapshot, evidence=evidence,
    )
    # Preflight covers independent source and model authorities. Exercise the
    # original permit and receipt clock checks without issuing those authorities.
    monkeypatch.setattr(lifecycle, "_preflight", lambda *_args, **_kwargs: ())
    return lifecycle, app, lease, resources, permit, task, binding, snapshot, evidence, clock


def _renew_formal_probe_clock(clock, seconds, *, utc):
    clock._monotonic = lambda: 100.0 + seconds
    clock._probe_offset = lambda *, attempts: 0.0
    clock._utcnow = lambda: utc
    generation = clock.calibration_generation
    assert clock().lower == utc
    assert clock.calibration_generation == generation + 1


@pytest.mark.parametrize("change, expected", [
    ("renewal", None),
    ("source", "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_CHANGED"),
    ("utc_rollback", "PAPER_INFERENCE_QUALIFICATION_TRUSTED_CLOCK_ROLLBACK"),
    ("monotonic_rollback", "PAPER_TRUSTED_CLOCK_ROLLBACK"),
    ("deadline", "PAPER_INFERENCE_QUALIFICATION_TRUSTED_CLOCK_EXPIRED"),
    ("stale", "PAPER_TRUSTED_CLOCK_STALE"),
    ("realigning", "PAPER_TRUSTED_CLOCK_REALIGNING"),
    ("pause", "PAPER_INFERENCE_QUALIFICATION_PERMIT_REVOKED"),
])
def test_formal_probe_clock_between_roles(formal_probe_clock, change, expected):
    lifecycle, app, lease, resources, permit, task, binding, snapshot, evidence, clock = formal_probe_clock

    def check():
        lifecycle._assert_permit(
            permit, resources=resources, application=app, profile_lease=lease,
            execution_policy=app.spec.policy, task=task, binding=binding, snapshot=snapshot, evidence=evidence,
        )

    check()
    initial = clock._sampled_at_utc
    if change == "renewal":
        _renew_formal_probe_clock(clock, 45, utc=initial + timedelta(seconds=45))
        check()
        return
    if change == "source":
        clock._source = resources_module._resolve_clock_source(resources_module.PAPER_CLOUDFLARE_CLOCK_BINDING_ID)
    elif change == "utc_rollback":
        clock._sampled_at_utc -= timedelta(seconds=2)
    elif change == "monotonic_rollback":
        clock._monotonic = lambda: 99.0
    elif change == "deadline":
        _renew_formal_probe_clock(clock, 100, utc=datetime.fromisoformat(task.expires_at) - timedelta(seconds=1))
    elif change == "stale":
        clock._monotonic = lambda: 160.0
    elif change == "realigning":
        clock._monotonic = lambda: 145.0
        clock._probe_offset = lambda *, attempts: 0.0
        clock._utcnow = lambda: initial + timedelta(seconds=44.5)
        with pytest.raises(resources_module.PaperRuntimeResourceError, match=expected):
            clock()
        assert clock.calibration_generation == permit._clock_generation + 1
    elif change == "pause":
        with app.intervention_scope("PAUSE", {"command_key": "formal-clock-intervention"}):
            pass

    with pytest.raises((ValueError, resources_module.PaperRuntimeResourceError)) as rejected:
        check()
    assert getattr(rejected.value, "code", str(rejected.value)) == expected


def test_formal_probe_clock_before_first_publication(formal_probe_clock):
    from types import SimpleNamespace

    lifecycle, app, lease, resources, permit, task, binding, snapshot, evidence, clock = formal_probe_clock
    owner = resources._runtime_qualification_owner
    # Deliberately stop beyond the clock check. No paid role ran, so the
    # controlled receipt must never qualify or reach runtime publication.
    stop_code = "CONTROLLED_RECEIPT_STOP_AFTER_CLOCK"

    def stop_after_clock(*_args, **_kwargs):
        raise ValueError(stop_code)

    receipt = model_qualification_module._InferenceQualificationReceipt(
        task_id=task.task_id, run_id=permit._run_id, binding_hash=binding["binding_hash"],
        configuration_digest=permit._configuration_digest, policy_digest=permit._policy_digest,
        profile_id=permit._profile_id, account_id=permit._account_id, lease_nonce=permit._lease_nonce,
        permit_generation=owner._generation, publication_generation=None,
        control_gate=permit._control_gate_ref(), control_epoch=permit._control_epoch,
        clock_owner=clock, clock_generation=permit._clock_generation,
        clock_binding_id=permit._clock_binding_id, clock_provider_id=permit._clock_provider_id,
        clock_issued_lower=permit._clock_issued_lower, clock_issued_upper=permit._clock_issued_upper,
        probe_expires_at=task.expires_at, attempted_role_ids=(), route_digests=(), route_clients=(),
        usage_store=None, pit_source_rights=None, news_source_rights=None, task=task,
        binding=binding, evidence=evidence, snapshot=snapshot,
        news_capability=SimpleNamespace(validate_evidence=stop_after_clock),
    )
    lifecycle._receipt = receipt

    def receipt_failure():
        failures = []
        assert not lifecycle._receipt_current(
            receipt, resources=resources, application=app, profile_lease=lease,
            execution_policy=app.spec.policy, failure_codes=failures,
        )
        return failures

    assert receipt_failure() == [stop_code]
    initial = clock._sampled_at_utc
    _renew_formal_probe_clock(clock, 45, utc=initial + timedelta(seconds=45))
    assert receipt_failure() == [stop_code]
    _renew_formal_probe_clock(clock, 100, utc=datetime.fromisoformat(task.expires_at) - timedelta(seconds=1))
    assert receipt_failure() == ["PAPER_INFERENCE_QUALIFICATION_TRUSTED_CLOCK_EXPIRED"]


def test_trusted_clock_moving_bounds_expiry_and_same_owner_refresh_semantics():
    owner, resources, clock = _synthetic_clock_owner()
    configuration = {"clock_binding_id": resources_module.PAPER_DEFAULT_CLOCK_BINDING_ID}
    expiry = (clock._sampled_at_utc + timedelta(seconds=20)).isoformat()

    first = model_qualification_module._InferenceQualificationLifecycle._trusted_clock_state(
        owner, resources, configuration, expires_at=expiry,
    )
    clock._monotonic = lambda: 105.0
    second = model_qualification_module._InferenceQualificationLifecycle._trusted_clock_state(
        owner, resources, configuration, expires_at=expiry,
        expected_owner=clock, minimum_generation=1,
        expected_binding_id=clock._source.binding_id,
        expected_provider_id=clock.provider_id,
        issued_lower=first[3].lower, issued_upper=first[3].upper,
    )
    assert second[3].lower > first[3].lower

    clock._monotonic = lambda: 120.0
    with pytest.raises(ValueError, match="TRUSTED_CLOCK_EXPIRED"):
        model_qualification_module._InferenceQualificationLifecycle._trusted_clock_state(
            owner, resources, configuration, expires_at=expiry,
            expected_owner=clock, minimum_generation=1,
            issued_lower=first[3].lower, issued_upper=first[3].upper,
        )

    # Once published, the original probe expiry is historical. A later
    # bounded reading from the same continuous owner remains valid, while a
    # changed calibration is accepted only as a monotonic same-owner refresh.
    clock._monotonic = lambda: 120.0
    clock._probe_offset = lambda *, attempts: 0.0
    clock._sample_anchor = lambda _offset: (
        120.0, clock._sampled_at_utc + timedelta(seconds=20),
    )
    assert clock._refresh(120.0) == 120.0
    assert clock.calibration_generation == 2
    published_reading = model_qualification_module._InferenceQualificationLifecycle._trusted_clock_state(
        owner, resources, configuration, expires_at=None,
        expected_owner=clock, minimum_generation=1,
        expected_binding_id=clock._source.binding_id,
        expected_provider_id=clock.provider_id,
        issued_lower=first[3].lower, issued_upper=first[3].upper,
    )
    assert published_reading[2] == 2
    with pytest.raises(ValueError, match="TRUSTED_CLOCK_CHANGED"):
        model_qualification_module._InferenceQualificationLifecycle._trusted_clock_state(
            owner, resources, configuration, expires_at=None,
            expected_owner=clock, minimum_generation=3,
            expected_binding_id=clock._source.binding_id,
            expected_provider_id=clock.provider_id,
        )

    clock._monotonic = lambda: 99.0
    with pytest.raises(Exception):
        model_qualification_module._InferenceQualificationLifecycle._trusted_clock_state(
            owner, resources, configuration, expires_at=None,
            expected_owner=clock, minimum_generation=1,
            expected_binding_id=clock._source.binding_id,
            expected_provider_id=clock.provider_id,
        )


def test_clock_generation_read_does_not_wait_for_a_refresh_lock():
    _owner, _resources, clock = _synthetic_clock_owner()
    observed = []
    clock._lock.acquire()
    try:
        reader = Thread(target=lambda: observed.append(clock.calibration_generation))
        reader.start()
        reader.join(0.2)
        assert not reader.is_alive()
    finally:
        clock._lock.release()
    assert observed == [1]


def test_control_epoch_race_and_owner_revoke_cannot_adopt_synthetic_old_receipt(
    opened_config6,
):
    _profile, lease, bootstrap, _body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    configuration = json.loads(owner._configuration_json)
    gate, epoch = lifecycle._control_state(app)
    facts = {
        "task_id": "qprobe-controlled-old",
        "run_id": "RUN-controlled-old",
        "binding_hash": "a" * 64,
        "configuration_digest": configuration["digest"],
        "policy_digest": configuration["policy_digest"],
        "role_ids": [
            "market_analyst", "fundamental_analyst", "news_announcement_analyst",
            "counter_reviewer", "synthesizer",
        ],
        "route_digests": ["b" * 64],
    }
    receipt = model_qualification_module._InferenceQualificationReceipt(
        task_id=facts["task_id"], run_id=facts["run_id"], binding_hash=facts["binding_hash"],
        configuration_digest=configuration["digest"], policy_digest=configuration["policy_digest"],
        profile_id=app._safe15_identity()["profile_id"], account_id=configuration["account_id"],
        lease_nonce=lease._close_lease_nonce, permit_generation=owner._generation,
        publication_generation=None, control_gate=gate, control_epoch=epoch,
        clock_owner=owner._resource_bindings["ledger_clock"], clock_generation=1,
        clock_binding_id=configuration["clock_binding_id"], clock_provider_id="CONTROLLED",
        clock_issued_lower=datetime(2026, 10, 5, tzinfo=timezone.utc),
        clock_issued_upper=datetime(2026, 10, 5, tzinfo=timezone.utc),
        probe_expires_at="2026-10-05T08:15:00+00:00", attempted_role_ids=tuple(facts["role_ids"]),
        route_digests=tuple(facts["route_digests"]), route_clients=(), usage_store=object(),
        pit_source_rights=object(), news_source_rights=object(), task=object(), binding={},
        evidence={}, news_capability=object(), snapshot=object(),
    )
    lifecycle._receipt = receipt
    dependencies = (
        qualification_module._verified("configuration", {"controlled": True}),
        qualification_module._verified("model.inference", facts),
    )

    def team_store_rows():
        store = resources.research_team_record_store
        run_ids = {
            row.get("run_id") for row in store.list_bindings() + store.list_runs() + store.list_roles()
            if type(row.get("run_id")) is str
        }
        return (
            store.list_bindings(), store.list_runs(), store.list_roles(),
            tuple((run_id, store.list_requests(run_id)) for run_id in sorted(run_ids)),
        )

    before = team_store_rows()
    with app.intervention_scope("PAUSE", {"command_key": "controlled-qualification-race"}):
        pass
    assert not lifecycle._control_is_current(app, gate, epoch)
    assert not lifecycle.adopt_runtime_publication_generation(
        prior_generation=owner._generation, published_generation=owner._generation + 1,
        dependencies=dependencies, resources=resources, profile_lease=lease,
        execution_policy=app.spec.policy,
    )
    assert lifecycle._receipt is receipt

    prior_generation = owner._generation
    owner.revoke()
    assert lifecycle._receipt is None
    assert not lifecycle.adopt_runtime_publication_generation(
        prior_generation=prior_generation, published_generation=prior_generation + 1,
        dependencies=dependencies, resources=resources, profile_lease=lease,
        execution_policy=app.spec.policy,
    )
    after = team_store_rows()
    assert after == before


def _all_verified_published_rows(body):
    rows = list(_verified_preflight_rows(body))
    keys = {row.key for row in rows}
    keys.update({
        "market.pit.source_rights", "news.source_rights", "model.inference",
        "market.pit", "news.coverage", "valuation",
    })
    return tuple(
        qualification_module._verified(key, {"CONTROLLED_SYNTHETIC": key})
        for key in sorted(keys)
    )


def _install_synthetic_published_capability(
    *, owner, lifecycle, app, lease, configuration, dependencies,
):
    # Controlled lifecycle sentinel only. Callers supply synthetic dependency
    # rows and must never route this object through a public qualification
    # publication path or count it as real five-role evidence.
    from aq_next._paper_model_qualification import _InferenceQualificationReceipt

    generation = 7
    owner._generation = generation
    owner._revoked = False
    receipt = _InferenceQualificationReceipt(
        task_id="qprobe-controlled-clock-continuity",
        run_id="RUN-qprobe-controlled-clock-continuity",
        binding_hash="a" * 64,
        configuration_digest=configuration["digest"],
        policy_digest=configuration["policy_digest"],
        profile_id=app._safe15_identity()["profile_id"],
        account_id=configuration["account_id"],
        lease_nonce=lease._close_lease_nonce,
        permit_generation=generation - 1,
        publication_generation=generation,
        control_gate=object(), control_epoch=0,
        clock_owner=owner._resource_bindings["ledger_clock"],
        clock_generation=1,
        clock_binding_id=configuration["clock_binding_id"],
        clock_provider_id="CONTROLLED_CLOCK_PROVIDER",
        clock_issued_lower=datetime(2026, 10, 5, tzinfo=timezone.utc),
        clock_issued_upper=datetime(2026, 10, 5, tzinfo=timezone.utc),
        probe_expires_at="2026-10-05T08:15:00+00:00",
        attempted_role_ids=(
            "market_analyst", "fundamental_analyst", "news_announcement_analyst",
            "counter_reviewer", "synthesizer",
        ),
        route_digests=("b" * 64,), route_clients=(), usage_store=object(),
        pit_source_rights=object(), news_source_rights=object(), task=object(),
        binding={}, evidence={}, news_capability=object(), snapshot=object(),
    )
    capability = qualification_module.PaperRuntimeQualifiedCapability(
        owner=owner, lease=lease, generation=generation,
        binding_digest=owner._binding_digest(configuration),
        evidence_digest=qualification_module.digest([row.as_dict() for row in dependencies]),
        _token=qualification_module._CAPABILITY_TOKEN,
    )
    with lifecycle._lock:
        lifecycle._receipt = receipt
        lifecycle._active_permit = None
        lifecycle._active_binding_hash = None
    owner._published = capability
    return capability


def _transient_clock_rows(dependencies, clock_reason):
    model_reason = {
        "PAPER_TRUSTED_CLOCK_REALIGNING": "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REALIGNING",
        "PAPER_TRUSTED_CLOCK_REFRESHING": "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REFRESHING",
    }[clock_reason]
    replacements = {
        "trusted_clock": qualification_module._missing("trusted_clock", clock_reason),
        "model.inference": qualification_module._missing("model.inference", model_reason),
        "market.pit": qualification_module._missing("market.pit", "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED"),
        "news.coverage": qualification_module._missing("news.coverage", "PAPER_CONFIG6_NEWS_COVERAGE_NOT_QUALIFIED"),
    }
    return tuple(replacements.get(row.key, row) for row in dependencies)


@pytest.mark.parametrize(
    "clock_code",
    ("PAPER_TRUSTED_CLOCK_REALIGNING", "PAPER_TRUSTED_CLOCK_REFRESHING"),
)
def test_published_receipt_survives_only_same_owner_transient_clock_hold_then_revalidates(
    opened_config6, monkeypatch, clock_code,
):
    _profile, lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    configuration = json.loads(owner._configuration_json)
    published_rows = _all_verified_published_rows(body)
    capability = _install_synthetic_published_capability(
        owner=owner, lifecycle=lifecycle, app=app, lease=lease,
        configuration=configuration, dependencies=published_rows,
    )
    current_rows = list(_transient_clock_rows(
        published_rows, clock_code,
    ))
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: tuple(current_rows))
    monkeypatch.setattr(lifecycle, "_receipt_current", lambda *_args, **_kwargs: True)

    held = owner.inspect(resources=resources, profile_lease=lease, execution_policy=app.spec.policy)
    assert held.state == "NOT_READY"
    assert held.generation == capability._generation
    assert owner._published is capability
    assert owner._revoked is False

    current_rows[:] = published_rows
    recovered = owner.revalidate(
        capability, resources=resources, profile_lease=lease,
        execution_policy=app.spec.policy,
    )
    assert recovered is capability
    assert owner._generation == capability._generation
    assert owner._revoked is False


@pytest.mark.parametrize(
    "clock_code",
    ("PAPER_TRUSTED_CLOCK_STALE", "PAPER_TRUSTED_CLOCK_ROLLBACK"),
)
def test_published_receipt_is_permanently_revoked_by_stale_or_rollback(
    opened_config6, monkeypatch, clock_code,
):
    _profile, lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    configuration = json.loads(owner._configuration_json)
    published_rows = _all_verified_published_rows(body)
    capability = _install_synthetic_published_capability(
        owner=owner, lifecycle=lifecycle, app=app, lease=lease,
        configuration=configuration, dependencies=published_rows,
    )
    stale_rows = list(published_rows)
    stale_rows[stale_rows.index(next(row for row in stale_rows if row.key == "trusted_clock"))] = (
        qualification_module._missing("trusted_clock", clock_code)
    )
    stale_rows[stale_rows.index(next(row for row in stale_rows if row.key == "model.inference"))] = (
        qualification_module._missing("model.inference", "PAPER_CONFIG6_ROLE_INFERENCE_RECEIPT_INVALID")
    )
    stale_rows[stale_rows.index(next(row for row in stale_rows if row.key == "market.pit"))] = (
        qualification_module._missing("market.pit", "PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED")
    )
    stale_rows[stale_rows.index(next(row for row in stale_rows if row.key == "news.coverage"))] = (
        qualification_module._missing("news.coverage", "PAPER_CONFIG6_NEWS_COVERAGE_NOT_QUALIFIED")
    )
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: tuple(stale_rows))
    prior_generation = owner._generation

    report = owner.inspect(resources=resources, profile_lease=lease, execution_policy=app.spec.policy)
    assert report.state == "REVOKED"
    assert report.generation == prior_generation + 1
    assert owner._published is None
    assert owner._revoked is True
    assert capability._generation == prior_generation


def test_transient_clock_never_masks_an_unverified_independent_owner(
    opened_config6, monkeypatch,
):
    _profile, lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    configuration = json.loads(owner._configuration_json)
    published_rows = _all_verified_published_rows(body)
    capability = _install_synthetic_published_capability(
        owner=owner, lifecycle=lifecycle, app=app, lease=lease,
        configuration=configuration, dependencies=published_rows,
    )
    mixed_rows = list(_transient_clock_rows(
        published_rows, "PAPER_TRUSTED_CLOCK_REALIGNING",
    ))
    rights_index = next(index for index, row in enumerate(mixed_rows) if row.key == "market.pit.source_rights")
    mixed_rows[rights_index] = qualification_module._missing(
        "market.pit.source_rights", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY",
    )
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: tuple(mixed_rows))
    monkeypatch.setattr(lifecycle, "_receipt_current", lambda *_args, **_kwargs: True)
    prior_generation = owner._generation

    report = owner.inspect(resources=resources, profile_lease=lease, execution_policy=app.spec.policy)
    assert report.state == "REVOKED"
    assert report.generation == prior_generation + 1
    assert owner._published is None
    assert owner._revoked is True
    assert capability._generation == prior_generation


def test_fresh_receipt_recheck_can_follow_an_earlier_transient_status_sample(
    opened_config6, monkeypatch,
):
    _profile, lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    configuration = json.loads(owner._configuration_json)
    published_rows = _all_verified_published_rows(body)
    capability = _install_synthetic_published_capability(
        owner=owner, lifecycle=lifecycle, app=app, lease=lease,
        configuration=configuration, dependencies=published_rows,
    )
    rows = list(published_rows)
    clock_index = next(index for index, row in enumerate(rows) if row.key == "trusted_clock")
    rows[clock_index] = qualification_module._missing(
        "trusted_clock", "PAPER_TRUSTED_CLOCK_REALIGNING",
    )
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: tuple(rows))
    monkeypatch.setattr(lifecycle, "_receipt_current", lambda *_args, **_kwargs: True)

    report = owner.inspect(resources=resources, profile_lease=lease, execution_policy=app.spec.policy)
    assert report.state == "NOT_READY"
    assert report.generation == capability._generation
    assert owner._published is capability
    rows[:] = published_rows
    assert owner.revalidate(
        capability, resources=resources, profile_lease=lease,
        execution_policy=app.spec.policy,
    ) is capability


def test_transient_clock_receipt_check_runs_every_other_owner_check_first(
    opened_config6, monkeypatch,
):
    from dataclasses import replace
    from types import SimpleNamespace
    import aq_next.providers.budgeted as budgeted_module

    _profile, lease, bootstrap, body = opened_config6
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    runtime = app._runtime
    owner = resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    configuration = json.loads(owner._configuration_json)
    published_rows = _all_verified_published_rows(body)
    capability = _install_synthetic_published_capability(
        owner=owner, lifecycle=lifecycle, app=app, lease=lease,
        configuration=configuration, dependencies=published_rows,
    )
    route_digest = "c" * 64
    usage_store = object()

    class ControlledBudgetedModelClient:
        pass

    client = ControlledBudgetedModelClient()
    client.budget_store = usage_store
    monkeypatch.setattr(budgeted_module, "BudgetedModelClient", ControlledBudgetedModelClient)
    monkeypatch.setattr(resources, "research_team_runner_factory", SimpleNamespace(
        _route_clients={route_digest: client},
    ))
    pit_rights, news_rights = object(), object()
    lifecycle._source_rights = {"pit": pit_rights, "news": news_rights}
    calls = []
    receipt = replace(
        lifecycle._receipt,
        binding={
            "task_id": "qprobe-controlled-clock-continuity",
            "binding_hash": "a" * 64,
            "preset_digest": configuration["digest"],
            "usage_grant": {"account_id": configuration["account_id"]},
        },
        route_digests=(route_digest,), route_clients=((route_digest, client),),
        usage_store=usage_store, pit_source_rights=pit_rights,
        news_source_rights=news_rights, evidence={}, snapshot=object(),
        news_capability=SimpleNamespace(
            validate_evidence=lambda *_args, **_kwargs: calls.append("news"),
        ),
    )
    lifecycle._receipt = receipt
    monkeypatch.setattr(runtime, "_verify_issued_snapshot", lambda _snapshot: calls.append("snapshot"))
    monkeypatch.setattr(lifecycle, "_preflight", lambda *_args, **_kwargs: ())
    monkeypatch.setattr(
        model_qualification_module._InferenceQualificationLifecycle,
        "_trusted_clock_state",
        staticmethod(lambda *_args, **_kwargs: calls.append("trusted-clock") or
                     (_ for _ in ()).throw(ValueError("PAPER_TRUSTED_CLOCK_REALIGNING"))),
    )
    monkeypatch.setattr(
        model_qualification_module._InferenceQualificationLifecycle,
        "_read_success_route_digests",
        staticmethod(lambda *_args: (route_digest,)),
    )
    monkeypatch.setattr(
        model_qualification_module._InferenceQualificationLifecycle,
        "_validate_run_receipt",
        staticmethod(lambda **_kwargs: calls.append("five-role-receipt") or True),
    )

    failures = []
    assert not lifecycle._receipt_current(
        receipt, resources=resources, application=app, profile_lease=lease,
        execution_policy=app.spec.policy, failure_codes=failures,
    )
    assert calls == ["trusted-clock", "snapshot", "news", "five-role-receipt"]
    assert failures == ["PAPER_TRUSTED_CLOCK_REALIGNING"]

    calls.clear()
    failures.clear()
    monkeypatch.setattr(
        lifecycle, "_preflight", lambda *_args, **_kwargs: ("PAPER_MODEL_GRANT_REVOKED",),
    )
    assert not lifecycle._receipt_current(
        receipt, resources=resources, application=app, profile_lease=lease,
        execution_policy=app.spec.policy, failure_codes=failures,
    )
    assert calls == []
    assert failures == []
