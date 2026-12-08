"""Controlled daily risk-policy identity and original Session binding checks.

These scenarios exercise data compatibility and the existing App/Session
binding owners. They do not qualify a Root preset, Source, model or execution.
"""
from copy import deepcopy

from aq_next.daily_scope_adoption import (
    _rebuild_daily_scope_risk_policy, _register_and_bind,
)
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.ledger import canonical
from aq_next.paper_session import _ledger_binding
from test_daily_scope_adoption import (
    _clock_callback, _source, _subject, publication_host,
)
from test_daily_source_consumer_binding import daily_source_host  # noqa: F401


def test_nonrisk_compatible_registered_policy_is_reused(publication_host):
    """A Root policy is data-compatible here; this is not preset qualification."""
    _bootstrap, app, resources, _market, _settings, _clock, _scope = publication_host
    lineage = read_daily_scope_lineage(
        scheduler=app._scheduler,
        ledger=app._runtime._ledger,
        store=resources.snapshot_store,
        root_spec=app.spec,
    )
    approved = app.spec.policy

    selected = _rebuild_daily_scope_risk_policy(
        lineage.current, approved, root_policy=approved,
    )

    state = app._runtime._ledger.snapshot()
    assert selected is approved
    assert app._runtime._ledger.policies[approved.policy_id] is approved
    assert state["policy_bindings"][approved.policy_id] == canonical(approved.manifest())


def test_prebound_original_scope_components_stay_idempotent_and_cold_reopen(
    publication_host, monkeypatch,
):
    """An already-published calendar accepts an original App-bound Root policy."""
    bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    profile, lease = app._profile_dir, app._profile_lease
    root_spec = app.spec
    clock.value = "2026-11-05T16:00:00+08:00"
    monkeypatch.setattr("aq_next.daily_scope_adoption._assert_clock", _clock_callback)
    producer = _source(app)
    app._publish_future_daily_scope(
        producer=producer, subject=_subject(app, resources), include_universe=False,
    )
    lineage = read_daily_scope_lineage(
        scheduler=app._scheduler,
        ledger=app._runtime._ledger,
        store=resources.snapshot_store,
        root_spec=root_spec,
    )
    assert lineage.current.calendar_id != root_spec.calendar_id

    ledger = app._runtime._ledger
    before = deepcopy(ledger.snapshot())
    command_key = "controlled-daily-risk-scope-bind-noop"
    first = _register_and_bind(
        ledger, root_spec.policy, lineage.current.calendar_id,
        lineage.current.trading_days, command_key=command_key, application=app,
    )
    after = deepcopy(ledger.snapshot())
    receipt = app._runtime._session_store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key=command_key,
    )
    second = _register_and_bind(
        ledger, root_spec.policy, lineage.current.calendar_id,
        lineage.current.trading_days, command_key=command_key, application=app,
    )

    assert first["status"] == second["status"] == "BOUND"
    # Both original registries already contain these independent identities;
    # no extra Ledger write or fabricated control receipt is needed.
    assert receipt is None
    assert ledger.snapshot() == after
    for field in before.keys() - {"version", "policy_bindings", "calendar_bindings"}:
        assert canonical(after[field]) == canonical(before[field]), field
    assert after["policy_bindings"][root_spec.policy.policy_id] == canonical(
        root_spec.policy.manifest(),
    )
    assert after["calendar_bindings"][lineage.current.calendar_id] == list(
        lineage.current.trading_days,
    )
    meta, *_ = app._runtime._session_store._read_verified()
    assert meta["ledger_binding_hash"] == _ledger_binding(after)

    bootstrap.close()
    reopened = create_bootstrap_application(profile, lease)
    try:
        status = reopened.open_paper_application(
            command_key="controlled-daily-risk-scope-bind-cold-open",
        )
        actual = reopened.paper_application
        current = read_daily_scope_lineage(
            scheduler=actual._scheduler,
            ledger=actual._runtime._ledger,
            store=reopened._paper_resources.snapshot_store,
            root_spec=actual.spec,
        )
        assert status["status"] == "NOT_READY"
        assert actual.spec.account_configuration_digest == root_spec.account_configuration_digest
        assert current.current.scope_id == lineage.current.scope_id
        assert actual._runtime._ledger.snapshot() == after
        meta, *_ = actual._runtime._session_store._read_verified()
        assert meta["ledger_binding_hash"] == _ledger_binding(after)
    finally:
        reopened.close()
