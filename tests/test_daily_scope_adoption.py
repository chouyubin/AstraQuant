"""CONTROLLED publication with original source pins and account stores.

The clock reader is isolated by an explicit controlled callback. Original
trusted-clock admission is checked separately; this is not real Source/UAT.
"""
from collections.abc import Mapping
import threading

import pytest

import aq_next.daily_scope_adoption as adoption
import aq_next.paper_application as application_module
from aq_next.data.trading_calendar import TradingCalendarProducer
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.paper_account_config import (
    build_config6_prospective_candidate_v2, build_config6_prospective_subject,
)
from aq_next.persistence.ledger import canonical
from aq_next.providers.budgeted import BudgetStore
from test_config6_calendar_generation import _calendar, _candidate, _controlled_directory, _provider
from test_daily_source_consumer_binding import daily_source_host


@pytest.fixture
def publication_host(monkeypatch, request):
    original_open = application_module.open_assembled_paper_application

    def static_open(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)
    return request.getfixturevalue("daily_source_host")


def _thaw(value):
    if isinstance(value, Mapping):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value


def _subject(app, resources, *, account_id=None):
    candidate = _candidate(account_id or app.spec.account_id)
    seed = {name: _thaw(getattr(candidate, name)) for name in candidate.__dataclass_fields__
            if name != "prospective_candidate_digest"}
    lifecycle = app._profile_lease.observe_lifecycle()
    seed["profile_binding_hash"] = BudgetStore.acquire_config6_owner(
        app._profile_dir / "model-budget.sqlite3", profile_lease=app._profile_lease,
    )._profile_binding_hash()
    seed["profile_lease_instance_nonce"] = lifecycle.lease_instance_nonce
    seed["profile_lease_lifecycle_generation"] = lifecycle.lifecycle_generation
    return build_config6_prospective_subject(build_config6_prospective_candidate_v2(seed_payload=seed))


def _source(app):
    provider = _provider(_controlled_directory())
    provider.fetch_directory()  # original provider, controlled local worker result
    producer = TradingCalendarProducer(
        app._profile_dir, profile_lease=app._profile_lease, directory_provider=provider,
        fetch=lambda: pytest.fail("publication must not fetch"),
        clock=lambda: pytest.fail("source observation must not sample a clock"),
    )
    producer._write_cache(_calendar(60))
    return producer


def _clock_callback(app, resources):
    reading = app._runtime._ledger.clock()
    return reading, resources.research_clock()


def test_original_pinned_publication_appends_only_versions_and_retry_is_unchanged(publication_host, monkeypatch):
    _bootstrap, app, resources, market, _settings, clock, _scope = publication_host
    assert app._scheduler_thread is app._research_thread is None
    clock.value = "2026-11-05T16:00:00+08:00"
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    producer = _source(app)
    subject = _subject(app, resources)
    original_bind = adoption._register_and_bind
    original_install = app._scheduler.install_manifest

    def pinned_bind(*args, **kwargs):
        assert producer._config6_pin_depth.get(threading.get_ident(), 0) >= 2
        return original_bind(*args, **kwargs)

    def pinned_install(*args, **kwargs):
        assert producer._config6_pin_depth.get(threading.get_ident(), 0) >= 2
        return original_install(*args, **kwargs)

    monkeypatch.setattr(adoption, "_register_and_bind", pinned_bind)
    monkeypatch.setattr(app._scheduler, "install_manifest", pinned_install)
    before = app._runtime._ledger.snapshot()
    scheduler_before = app._scheduler._read_verified()
    config_before = resources.runtime_qualification_binding()["configuration_canonical_json"]
    rights_before = dict(market._qualification_source_rights_issued)
    result = app._publish_future_daily_scope(producer=producer, subject=subject, include_universe=False)
    assert result["status"] == "PUBLISHED_PENDING_EXECUTION_QUALIFICATION"
    assert result["source_use_rights_issued"] is result["model_called"] is result["orders_changed"] is False
    after = app._runtime._ledger.snapshot()
    for name in before.keys() - {"version", "policy_bindings", "calendar_bindings"}:
        assert canonical(after[name]) == canonical(before[name]), name
    assert after["policy_bindings"][app.spec.policy.policy_id] == before["policy_bindings"][app.spec.policy.policy_id]
    assert after["calendar_bindings"][app.spec.calendar_id] == before["calendar_bindings"][app.spec.calendar_id]
    assert len(after["policy_bindings"]) == len(before["policy_bindings"]) + 1
    assert len(after["calendar_bindings"]) == len(before["calendar_bindings"]) + 1
    lineage = read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=app._runtime._ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    )
    assert lineage.current.scope_id == result["scope_id"]
    assert lineage.current.symbols == lineage.root.symbols
    assert len(lineage.current.trading_days) == 20
    verified = app._scheduler._read_verified()
    old_key = (app.spec.schedule.schedule_id, app.spec.schedule.version)
    assert verified["manifests"][old_key] == scheduler_before["manifests"][old_key]
    assert resources.runtime_qualification_binding()["configuration_canonical_json"] == config_before
    assert market._qualification_source_rights_issued == rights_before
    assert not app.spec.model_ready and not app.spec.paper_fill_ready
    again = app._publish_future_daily_scope(producer=producer, subject=subject, include_universe=False)
    assert again == {"status": "UNCHANGED", "scope_id": result["scope_id"]}
    assert app._runtime._ledger.snapshot() == after
    assert app._scheduler._read_verified()["head"] == verified["head"]


def test_foreign_subject_and_before_completion_refuse_without_account_append(publication_host, monkeypatch):
    _bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    clock.value = "2026-11-05T16:00:00+08:00"
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    producer = _source(app)
    before = app._runtime._ledger.snapshot()
    head = app._scheduler._read_verified()["head"]
    app._research_dispatch_claimed = True
    try:
        with pytest.raises(adoption.DailyScopeAdoptionError, match="^DAILY_SCOPE_APPLICATION_BUSY$"):
            app._publish_future_daily_scope(producer=producer, subject=_subject(app, resources), include_universe=False)
    finally:
        app._research_dispatch_claimed = False
    with pytest.raises(adoption.DailyScopeAdoptionError, match="^DAILY_SCOPE_ACCOUNT_PARENT_MISMATCH$"):
        app._publish_future_daily_scope(
            producer=producer, subject=_subject(app, resources, account_id="paper-account-controlled-other"),
            include_universe=False,
        )
    clock.value = "2026-11-05T15:30:00+08:00"
    with pytest.raises(adoption.DailyScopeAdoptionError, match="^DAILY_SCOPE_COMPLETE_DAY_PENDING$"):
        app._publish_future_daily_scope(producer=producer, subject=_subject(app, resources), include_universe=False)
    assert app._runtime._ledger.snapshot() == before
    assert app._scheduler._read_verified()["head"] == head
