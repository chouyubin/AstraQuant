"""CONTROLLED original Bootstrap restart of immutable future scope data.

Original stores/owners are real temp-profile objects. Source data and the
publication clock are explicit controlled fixtures, not real SOURCE/UAT.
"""
from copy import deepcopy
import json

import pytest

import aq_next.daily_scope_adoption as adoption
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.execution.daily_scope_policy import _parent_rebuild_config
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_account_config import PaperAccountConfigError, _validate_config6_ledger_binding
from aq_next.paper_bootstrap import create_bootstrap_application
from test_daily_scope_adoption import (
    _clock_callback, _source, _subject, publication_host,
)
from test_daily_source_consumer_binding import daily_source_host
from test_paper_application_config6_static_open import _assert_profile_unchanged, _profile_observation


def test_original_bootstrap_reopens_published_scope_with_root_configuration_retained(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    clock.value = "2026-11-05T16:00:00+08:00"
    lease = app._profile_lease
    profile = app._profile_dir
    root_spec = app.spec
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    result = app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, resources), include_universe=False,
    )
    assert result["status"] == "PUBLISHED_PENDING_EXECUTION_QUALIFICATION"
    before = deepcopy(app._runtime._ledger.snapshot())
    prior = read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=app._runtime._ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    )
    assert prior.current.scope_id != prior.root.scope_id
    prior_schedule = app._scheduler.status()
    bootstrap.close()
    lease.assert_owner()
    reopened = create_bootstrap_application(profile, lease)
    try:
        status = reopened.open_paper_application(command_key="controlled-scope-reopen")
        actual = reopened.paper_application
        current_resources = reopened._paper_resources
        current = read_daily_scope_lineage(
            scheduler=actual._scheduler, ledger=actual._runtime._ledger,
            store=current_resources.snapshot_store, root_spec=actual.spec,
        )
        assert actual is not app and actual._runtime is not app._runtime
        assert actual.spec.account_configuration_digest == root_spec.account_configuration_digest
        assert actual.spec.policy.manifest() == root_spec.policy.manifest()
        assert actual.spec.calendar_id == root_spec.calendar_id
        assert current.current.record() == prior.current.record()
        reopened_schedule = actual._scheduler.status()
        assert (reopened_schedule["schedule_id"], reopened_schedule["manifest_version"]) == (
            prior_schedule["schedule_id"], prior_schedule["manifest_version"],
        )
        after = actual._runtime._ledger.snapshot()
        assert after == before
        assert status["status"] == "NOT_READY"
        assert not current_resources.model_ready and not current_resources.data_ready
        assert not current_resources.paper_fill_ready
    finally:
        reopened.close()


@pytest.mark.parametrize("addition", ("calendar", "policy"))
def test_cold_daily_binding_rejects_unproven_append_without_repair(
    publication_host, addition,
):
    _bootstrap, app, resources, _market, _settings, _clock, _scope = publication_host
    policy = app.spec.policy
    calendar_id = app.spec.calendar_id
    if addition == "calendar":
        calendar_id = "CONTROLLED-UNPROVEN-CALENDAR"
    else:
        config = _parent_rebuild_config(policy)
        policy = paper_default_daily_policy_from_config(
            policy_id="CONTROLLED-UNPROVEN-POLICY", known_at=policy.known_at,
            instruments=tuple(rule.instrument_id for rule in policy.rules),
            lower=config["lower"], upper=config["upper"],
            max_position_lots=config["max_position_lots"],
            max_cash_fraction=policy.max_cash_fraction,
            minimum_listing_calendar_months=policy.minimum_listing_calendar_months,
            max_order_quantity=policy.max_order_quantity,
            participation_rate=policy.participation_rate,
            daily_bar_source_provider_contract_ids=config["source_provider_contract_ids"],
        )
    adoption._register_and_bind(
        app._runtime._ledger, policy, calendar_id, app.spec.calendar_days,
        command_key="controlled-unproven-append-" + addition,
    )
    configuration = json.loads(resources.runtime_qualification_binding()["configuration_canonical_json"])
    before = _profile_observation(app._profile_dir, app._profile_lease)
    state = deepcopy(app._runtime._ledger.snapshot())
    with pytest.raises(PaperAccountConfigError) as rejected:
        _validate_config6_ledger_binding(
            app._profile_dir, configuration, profile_lease=app._profile_lease,
        )
    assert rejected.value.code == "ACCOUNT_CONFIG_LEDGER_BINDING_INVALID"
    assert app._runtime._ledger.snapshot() == state
    _assert_profile_unchanged(app._profile_dir, app._profile_lease, before)
    assert not resources.data_ready and not resources.paper_fill_ready


def test_scheduler_publication_failure_reopens_inert_and_requires_pinned_retry(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    clock.value = "2026-11-05T16:00:00+08:00"
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    profile, lease = app._profile_dir, app._profile_lease
    prior_schedule = app._scheduler.status()

    def interrupted(*_args, **_kwargs):
        raise RuntimeError("CONTROLLED_SCHEDULER_PUBLICATION_FAILURE")

    with monkeypatch.context() as patch:
        patch.setattr(app._scheduler, "install_manifest", interrupted)
        with pytest.raises(RuntimeError, match="CONTROLLED_SCHEDULER_PUBLICATION_FAILURE"):
            app._publish_future_daily_scope(
                producer=_source(app), subject=_subject(app, resources), include_universe=False,
            )
    pending_state = deepcopy(app._runtime._ledger.snapshot())
    assert len(pending_state["calendar_bindings"]) == 2
    assert app._scheduler.status()["manifest_version"] == prior_schedule["manifest_version"]
    bootstrap.close()
    reopened = create_bootstrap_application(profile, lease)
    try:
        reopened.open_paper_application(command_key="controlled-pending-scope-reopen")
        current_app, current_resources = reopened.paper_application, reopened._paper_resources
        before_retry = read_daily_scope_lineage(
            scheduler=current_app._scheduler, ledger=current_app._runtime._ledger,
            store=current_resources.snapshot_store, root_spec=current_app.spec,
        )
        assert before_retry.current is before_retry.root
        assert current_app._scheduler.status()["manifest_version"] == prior_schedule["manifest_version"]
        assert current_app._runtime._ledger.snapshot() == pending_state
        producer = _source(current_app)
        original_bind = adoption._register_and_bind

        def pinned_bind(*args, **kwargs):
            import threading

            assert producer._config6_pin_depth.get(threading.get_ident(), 0) >= 2
            return original_bind(*args, **kwargs)

        monkeypatch.setattr(adoption, "_register_and_bind", pinned_bind)
        result = current_app._publish_future_daily_scope(
            producer=producer, subject=_subject(current_app, current_resources), include_universe=False,
        )
        assert result["status"] == "PUBLISHED_PENDING_EXECUTION_QUALIFICATION"
        after_retry = read_daily_scope_lineage(
            scheduler=current_app._scheduler, ledger=current_app._runtime._ledger,
            store=current_resources.snapshot_store, root_spec=current_app.spec,
        )
        assert after_retry.current.scope_id != after_retry.root.scope_id
        assert current_app._runtime._ledger.snapshot() == pending_state
        assert not current_resources.data_ready and not current_resources.paper_fill_ready
    finally:
        reopened.close()
