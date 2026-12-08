"""Controlled original CONFIG/7 calendar publication and reopen.

Only the upstream calendar bytes, clock transport, and synthetic profile
secret envelope are fixture inputs. The committed-order check below projects
the exact published scope in a data-only context; no order is submitted.
"""
from dataclasses import replace
import hashlib
import json
import os
import socket

import pytest

import aq_next.daily_scope_adoption as adoption
import aq_next.paper_application as application_module
from aq_next.daily_scope_account_spec import (
    DailyScopeAccountSpecError, build_daily_scope_account_spec_draft,
)
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.daily_scope_order import DailyScopeOrderContext
from aq_next.daily_scope_order_spec import (
    DailyScopeOrderSpecError, build_daily_scope_order_spec_draft,
)
from aq_next.daily_scope_source import daily_scope_source_view
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.ledger import canonical
from aq_next.providers import secret_store
from test_daily_scope_adoption import _clock_callback, _source, _subject
from test_daily_scope_task import _due_tick, _request
import test_daily_source_consumer_binding as source_fixture


_SYMBOLS = ("600000.SH", "000001.SZ")
_READ_SYMBOLS = ("000001.SZ", "600000.SH")


@pytest.fixture
def ordered_allowlist_host(tmp_path, monkeypatch):
    original_request = source_fixture.request
    original_open = application_module.open_assembled_paper_application
    fixture_envelopes = {}

    def allowlist_request(*args, **kwargs):
        return {**original_request(*args, **kwargs), "symbols": list(_SYMBOLS)}

    def static_open(**kwargs):
        return original_open(**{**kwargs, "auto_tick": False})

    def protect_fixture(raw, *, decrypt):
        if decrypt:
            assert raw in fixture_envelopes
            return fixture_envelopes[raw]
        value = json.loads(raw)
        assert (
            value.get("schema") == "AQN-CONNECTION/1"
            and value.get("api_key") == "controlled-test-only-secret"
            or value.get("schema") == "AQN-DATA-CONNECTIONS/1"
            and set(value["connections"]) == {"EFINANCE"}
            and not value["connections"]["EFINANCE"]["credentials"]
        )
        token = b"CONTROLLED-ORDER-DPAPI:" + hashlib.sha256(raw).digest()
        fixture_envelopes[token] = raw
        return token

    attempts = []

    def no_network(*args, **kwargs):
        attempts.append(True)
        pytest.fail("original scope publication/projection must be offline")

    monkeypatch.setattr(socket, "create_connection", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket.socket, "connect_ex", no_network)
    monkeypatch.setattr(socket.socket, "sendto", no_network)
    if os.name != "nt":
        monkeypatch.setattr(secret_store, "_crypt", protect_fixture)
    monkeypatch.setattr(source_fixture, "request", allowlist_request)
    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)

    opened = source_fixture.daily_source_host.__wrapped__(tmp_path, monkeypatch)
    try:
        yield next(opened)
    finally:
        opened.close()
    assert attempts == []


def _lineage(app, resources):
    return read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=app._runtime._ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    )


def _assert_scope_projection(app, resources, scope, task, clock):
    root = app.spec
    task_context = app._resolve_daily_scope_task_context(task)
    schedule = task_context.schedule
    assert task_context.scope == scope
    assert task_context.scope.symbols == _SYMBOLS
    task_spec = app._resolve_daily_scope_task_spec_draft(task).spec
    assert task_spec.symbols == _SYMBOLS
    assert task_spec.policy is scope.policy

    market = resources.snapshot_resolver.__self__
    with daily_scope_source_view(owner=market, resources=resources, application=app, task=task) as view:
        assert view.spec.symbols == view.research_read_context.business_symbols == _SYMBOLS
        assert view.read_symbols == _READ_SYMBOLS
        probe = resources.model_qualification_probe_scope(
            application=app, profile_lease=app._profile_lease, execution_policy=scope.policy,
            daily_scope_task=task,
        )
        assert probe.symbols == _READ_SYMBOLS

    # Close only an existing effective trading date using the original App's
    # account selector; its held/read union has its own canonical order.
    trading_day = task.scheduled_for[:10]
    clock.value = trading_day + "T16:30:00+08:00"
    account = app._resolve_daily_scope_account_context(trading_day=trading_day)
    assert account.scope == scope
    account_spec = build_daily_scope_account_spec_draft(
        root_spec=root, account_context=account, schedule=schedule,
    )
    assert account_spec.spec.symbols == _SYMBOLS
    assert account_spec.read_symbols == account.read_symbols == _READ_SYMBOLS

    # Only this data-only spec constructor is exercised for the order. No
    # receipt, admission or Ledger order is forged by the fixture.
    order = DailyScopeOrderContext(
        order_id="CONTROLLED-PROJECTION-ONLY", scope=scope, execution_policy=scope.policy,
        calendar_id=scope.calendar_id, trading_days=scope.trading_days,
        root_configuration_digest=root.account_configuration_digest,
    )
    order_spec = build_daily_scope_order_spec_draft(root_spec=root, order_context=order, schedule=schedule)
    assert order_spec.spec.symbols == _SYMBOLS
    assert order_spec.execution_policy is scope.policy
    for draft in (account_spec, order_spec):
        assert not draft.source_authority and not draft.activation_authority and not draft.execution_authority

    wrong_scope = replace(scope, symbols=_READ_SYMBOLS)
    with pytest.raises(DailyScopeAccountSpecError, match="CONTEXT_INVALID: scope symbols"):
        build_daily_scope_account_spec_draft(
            root_spec=root, account_context=replace(account, scope=wrong_scope), schedule=schedule,
        )
    with pytest.raises(DailyScopeOrderSpecError, match="CONTEXT_INVALID: scope symbols"):
        build_daily_scope_order_spec_draft(
            root_spec=root, order_context=replace(order, scope=wrong_scope), schedule=schedule,
        )


def test_calendar_only_successor_keeps_bound_allowlist_order_on_publish_and_restart(ordered_allowlist_host):
    bootstrap, app, resources, market, _settings, clock, _scope = ordered_allowlist_host
    root = app.spec
    assert root.universe_mode is None and root.symbols == _SYMBOLS
    assert tuple(rule.instrument_id for rule in root.policy.rules) == _SYMBOLS
    clock.value = "2026-11-05T16:00:00+08:00"

    old_state = app._runtime._ledger.snapshot()
    old_manifest_key = (root.schedule.schedule_id, root.schedule.version)
    old_manifest = app._scheduler._read_verified()["manifests"][old_manifest_key]
    result = app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, resources), include_universe=False,
    )
    assert result["status"] == "PUBLISHED_PENDING_EXECUTION_QUALIFICATION"
    assert result["source_use_rights_issued"] is result["model_called"] is result["orders_changed"] is False
    lineage = _lineage(app, resources)
    scope = lineage.current
    assert scope.scope_id == result["scope_id"] and scope.parent_scope_id == lineage.root.scope_id
    assert scope.universe_id == lineage.root.universe_id
    assert scope.symbols == _SYMBOLS
    assert tuple(rule.instrument_id for rule in scope.policy.rules) == _SYMBOLS
    assert lineage.root.symbols == _SYMBOLS and app.spec is root

    # Use a real original Scheduler task; the fixture does not run a ready
    # model or claim finance succeeded. Its persisted scope is all we need.
    task = _request(app._scheduler, _due_tick(app._scheduler))
    assert task.daily_scope_binding_json == scope.binding_json
    ledger_before_reads = app._runtime._ledger.snapshot()
    scheduler_before_reads = app._scheduler._read_verified()
    assert scheduler_before_reads["manifests"][old_manifest_key] == old_manifest
    assert ledger_before_reads["policy_bindings"][root.policy.policy_id] == old_state["policy_bindings"][root.policy.policy_id]
    assert ledger_before_reads["policy_bindings"][scope.policy.policy_id] == canonical(scope.policy.manifest())
    _assert_scope_projection(app, resources, scope, task, clock)
    assert app._runtime._ledger.snapshot() == ledger_before_reads
    assert app._scheduler._read_verified()["head"] == scheduler_before_reads["head"]
    assert market._qualification_source_rights_issued == {}

    profile, lease = app._profile_dir, app._profile_lease
    bootstrap.close()
    reopened = create_bootstrap_application(profile, lease)
    try:
        reopened.open_paper_application(command_key="controlled-ordered-calendar-reopen")
        new = reopened.paper_application
        new_resources = reopened._paper_resources
        assert new is not app and new.spec.account_configuration_digest == root.account_configuration_digest
        reopened_lineage = _lineage(new, new_resources)
        assert reopened_lineage.current.record() == scope.record()
        assert new._runtime._ledger.snapshot() == ledger_before_reads
        assert new._scheduler._read_verified()["manifests"] == scheduler_before_reads["manifests"]
        assert _request(new._scheduler, task.task_key) == task
        _assert_scope_projection(new, new_resources, reopened_lineage.current, task, clock)
        assert new._runtime._ledger.snapshot() == ledger_before_reads
        assert new._scheduler._read_verified()["manifests"] == scheduler_before_reads["manifests"]
    finally:
        reopened.close()
