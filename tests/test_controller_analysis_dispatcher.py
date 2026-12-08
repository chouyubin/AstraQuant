"""Only the new resource borrowing lifecycle; no provider/account operations."""
from contextlib import contextmanager
from threading import Lock
from types import SimpleNamespace

import pytest

from aq_next.paper_runtime_resources import PaperRuntimeResources, PaperRuntimeResourceError
from aq_next.providers.budgeted import BudgetKind
import aq_next.persistence.profile_cut_authority as authority


@pytest.fixture
def binding(monkeypatch):
    log = []
    @contextmanager
    def operation():
        log.append("lease_enter")
        try:
            yield
        finally:
            log.append("lease_exit")
    lease = SimpleNamespace(operation=operation)
    monkeypatch.setattr(authority, "assert_profile_transfer_execution_allowed", lambda **_: None)
    meta = dict(account_id="account", profile_binding="profile", session_id="session", configuration_digest="config")
    client = SimpleNamespace(
        usage_grant_identity=("model-grant", 1, "account", BudgetKind.MODEL),
        assert_usage_grant_active=lambda: log.append("grant_checked"), budget_store=object(),
    )
    runtime = SimpleNamespace(
        _session_store=SimpleNamespace(verify_context=lambda **_: dict(meta)),
        _ledger=SimpleNamespace(snapshot=lambda: {}), _strategy_version="v1",
        _coordinator=SimpleNamespace(jobs_path="unused"), _session_metadata=dict(meta),
        _budget_client=client,
    )
    app = SimpleNamespace(_lock=Lock())
    dispatcher = object()
    def prepare(**kwargs):
        assert app._lock.acquire(blocking=False), "preparation held the order-pump App lock"
        app._lock.release()
        assert kwargs["model_grant_identity"] == client.usage_grant_identity
        assert kwargs["model_budget_store"] is client.budget_store
        assert kwargs["analysis_only"] is True
        log.append("prepared")
        return dispatcher
    factory = SimpleNamespace(prepare_observation_only=prepare)
    fallback_owner = SimpleNamespace(revoke_all=lambda: log.append("revoked"))
    factory._model_fallback_factory_builder = lambda **_: (factory, fallback_owner)
    def host(**kwargs):
        assert kwargs["application"] is app
        assert kwargs["profile_lease"] is lease
        assert kwargs["require_quiescent"] is False
        return runtime
    resources = SimpleNamespace(_assert_research_observation_host=host, research_team_runner_factory=factory)
    return resources, app, lease, runtime, dispatcher, factory, log


def test_model_wait_borrows_original_grant_without_app_lock(binding):
    resources, app, lease, _, expected, _, log = binding
    with PaperRuntimeResources.analysis_only_dispatcher(resources, application=app, profile_lease=lease) as dispatcher:
        assert dispatcher is expected
        assert app._lock.acquire(blocking=False), "model wait blocked order pump"
        app._lock.release()
        assert log[0] == "lease_enter"
        assert "lease_exit" not in log
    assert log[-2:] == ["revoked", "lease_exit"]


def test_caller_failure_still_releases_borrowed_fallback(binding):
    resources, app, lease, _, _, _, log = binding
    with pytest.raises(ValueError, match="analysis failed"):
        with PaperRuntimeResources.analysis_only_dispatcher(resources, application=app, profile_lease=lease):
            raise ValueError("analysis failed")
    assert log[-2:] == ["revoked", "lease_exit"]


def test_session_change_during_prepare_cannot_yield_dispatcher(binding):
    resources, app, lease, runtime, _, factory, log = binding
    original = factory.prepare_observation_only
    def changed(**kwargs):
        result = original(**kwargs)
        runtime._session_metadata = {**runtime._session_metadata, "session_id": "replacement"}
        return result
    factory.prepare_observation_only = changed
    with pytest.raises(PaperRuntimeResourceError) as exc:
        with PaperRuntimeResources.analysis_only_dispatcher(resources, application=app, profile_lease=lease):
            pytest.fail("stale session yielded an analysis dispatcher")
    assert exc.value.code == "PAPER_ANALYSIS_ONLY_CONTEXT_CHANGED"
    assert log[-2:] == ["revoked", "lease_exit"]
