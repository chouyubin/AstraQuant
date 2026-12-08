"""CONTROLLED daily scope qualification seams; no network or product readiness."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3

import pytest

import aq_next.paper_application as application_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_runtime_qualification import (
    PaperRuntimeQualificationError,
    _verified,
)
from aq_next.persistence.ledger import ClockReading, canonical
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_daily_account_config import request
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


def _forbidden(calls, label):
    def call(*_args, **_kwargs):
        calls.append(label)
        raise AssertionError(f"{label} must not be called")
    return call


@pytest.fixture
def daily_owner(tmp_path, monkeypatch):
    original_open = application_module.open_assembled_paper_application

    def static_open(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)
    catalog = AccountCatalog(tmp_path / "daily-scope-catalog")
    created = catalog.create_account(
        name="CONTROLLED daily scope", initial_cash="100000.00",
        command_key="daily-scope-create",
    )
    profile = catalog.profile_path(created["account_id"])
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        route, _ = _controlled_model_binding(profile, profile_lease=lease)
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        body = save_account_configuration(
            profile, profile_lease=lease, command_key="daily-scope-save",
            configuration=request(created["account_id"], routes=routes),
        )
        assemble_account_siblings(
            profile, lease, command_key="daily-scope-assemble",
        )
        calls = []

        # Keep the original WindowsNtpClock type/provider while making its
        # startup probe deterministic and local. No network probe is allowed.
        monkeypatch.setattr(
            resources_module.WindowsNtpClock, "_probe_offset",
            lambda _self, *, attempts: 0.0,
        )
        monkeypatch.setattr(
            resources_module, "_paper_provider_factories",
            lambda *_args, **_kwargs: (_forbidden(calls, "provider"),),
        )
        monkeypatch.setattr(
            resources_module, "_verify_model_inference",
            _forbidden(calls, "model"),
        )
        monkeypatch.setattr(
            resources_module.ObservedPaperMarketData, "probe",
            _forbidden(calls, "source"),
        )
        bootstrap = create_bootstrap_application(profile, lease)
        status = bootstrap.open_paper_application(
            command_key="daily-scope-open",
        )
        application = bootstrap.paper_application
        resources = bootstrap._paper_resources
        assert status["status"] == "NOT_READY"
        assert application.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert not resources.model_ready and not resources.data_ready
        assert not resources.paper_fill_ready
        bound = bootstrap.bind_execution_policy(command_key="daily-scope-bind")
        assert bound["status"] == "BOUND"
        owner = resources._runtime_qualification_owner
        yield {
            "profile": profile,
            "lease": lease,
            "bootstrap": bootstrap,
            "body": body,
            "application": application,
            "resources": resources,
            "owner": owner,
            "calls": calls,
        }
    finally:
        if bootstrap is not None:
            bootstrap.close()
        lease.close()
        _lease_support.clear()


def _call_clock(ctx, **overrides):
    kwargs = {
        "resources": ctx["resources"],
        "application": ctx["application"],
        "profile_lease": ctx["lease"],
        "execution_policy": ctx["application"].spec.policy,
    }
    kwargs.update(overrides)
    return ctx["owner"].daily_scope_clock_reading(**kwargs)


def _execution_row(ctx):
    rows = ctx["owner"]._checked_dependencies(
        resources=ctx["resources"],
        profile_lease=ctx["lease"],
        execution_policy=ctx["application"].spec.policy,
    )
    return next(row for row in rows if row.key == "execution_policy")



def _simple_extra_policy(policy):
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config

    rule = policy.rules[0]
    return paper_default_policy_from_config(
        policy_id="daily-scope-config6-extra@1",
        known_at=policy.known_at,
        instruments=tuple(item.instrument_id for item in policy.rules),
        lower=rule.lower,
        upper=rule.upper,
        max_position_lots=1,
        max_cash_fraction=policy.max_cash_fraction,
        minimum_listing_calendar_months=policy.minimum_listing_calendar_months,
    )

def _extra_policy(policy):
    from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
    from aq_next.persistence.ledger import daily_open_capability

    block = daily_open_capability(policy.manifest())
    if block is None:
        raise AssertionError("daily root policy missing daily capability")
    rule = policy.rules[0]
    return paper_default_daily_policy_from_config(
        policy_id="daily-scope-extra-policy@1",
        known_at=policy.known_at,
        instruments=tuple(item.instrument_id for item in policy.rules),
        participation_rate=block["participation_rate"],
        daily_bar_source_provider_contract_ids=tuple(block["source_provider_contract_ids"]),
        max_order_quantity=policy.max_order_quantity,
        lower=rule.lower,
        upper=rule.upper,
        max_position_lots=1,
        max_cash_fraction=policy.max_cash_fraction,
        minimum_listing_calendar_months=policy.minimum_listing_calendar_months,
    )

def _register_extra_binding(ctx, *, calendar_id="DAILY-SCOPE-EXTRA-CALENDAR"):
    ledger = ctx["application"]._runtime._ledger
    policy = _extra_policy(ctx["application"].spec.policy)
    days = list(ctx["application"].spec.calendar_days)
    ledger.policies[policy.policy_id] = policy
    ledger.calendars[calendar_id] = days
    before = ledger.snapshot()
    ledger.bind_execution_policy(
        "daily-scope-extra-bind", before["version"], policy=policy,
        calendar_id=calendar_id, calendar_days=days,
    )
    return policy, calendar_id, days


def _rewrite_state(profile, lease, mutate):
    """Rewrite one controlled Ledger state row and its trailing audit hash."""
    path = profile / "paper.sqlite3"
    with lease.operation():
        connection = sqlite3.connect(path, isolation_level=None)
        try:
            connection.row_factory = sqlite3.Row
            state_row = connection.execute(
                "SELECT body FROM state WHERE id=1"
            ).fetchone()
            state = json.loads(state_row["body"])
            mutate(state)
            state_body = canonical(state)
            connection.execute(
                "UPDATE state SET body=? WHERE id=1", (state_body,)
            )
            audit = connection.execute(
                'SELECT seq,body,previous,"digest" FROM audit ORDER BY seq DESC LIMIT 1'
            ).fetchone()
            event = json.loads(audit["body"])
            event["state_hash"] = hashlib.sha256(state_body.encode("utf-8")).hexdigest()
            event_body = canonical(event)
            event_digest = hashlib.sha256(
                (audit["previous"] + event_body).encode("utf-8")
            ).hexdigest()
            connection.execute(
                'UPDATE audit SET body=?,"digest"=? WHERE seq=?',
                (event_body, event_digest, audit["seq"]),
            )
        finally:
            connection.close()


def test_daily_scope_clock_is_independent_of_static_model_and_source_flags(
    daily_owner, monkeypatch,
):
    ctx = daily_owner
    owner = ctx["owner"]
    monkeypatch.setattr(
        owner, "_collect",
        _forbidden(ctx["calls"], "collect"),
    )
    monkeypatch.setattr(
        owner, "_daily_source_dependencies",
        _forbidden(ctx["calls"], "source-dependencies"),
    )
    generation = owner._generation
    published = owner._published
    reading = _call_clock(ctx)
    assert type(reading) is ClockReading
    assert reading.origin == ctx["resources"].ledger_clock.provider_id
    assert reading.lower.tzinfo is not None and reading.upper.tzinfo is not None
    assert reading.lower <= reading.upper
    from aq_next.daily_scope_adoption import _assert_clock

    publication_reading, now = _assert_clock(ctx["application"], ctx["resources"])
    assert publication_reading.origin == reading.origin
    assert now == publication_reading.lower and now >= reading.lower
    assert owner._generation == generation and owner._published is published
    assert not ctx["resources"].model_ready
    assert not ctx["resources"].data_ready
    assert not ctx["resources"].paper_fill_ready
    assert ctx["calls"] == []


def test_daily_scope_clock_refuses_replaced_foreign_wrong_rollback_and_closed_owners(
    daily_owner, monkeypatch,
):
    ctx = daily_owner
    owner = ctx["owner"]
    resources = ctx["resources"]
    clock = resources.ledger_clock

    with monkeypatch.context() as scope:
        scope.setattr(resources, "ledger_clock", resources_module.LocalBoundedClock())
        with pytest.raises(PaperRuntimeQualificationError) as rejected:
            _call_clock(ctx)
        assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CHANGED"

    with monkeypatch.context() as scope:
        foreign_calls = []

        def foreign():
            foreign_calls.append("must-not-invoke")
            return ClockReading(datetime.now(timezone.utc), datetime.now(timezone.utc), clock.provider_id)
        scope.setitem(vars(clock), "commit_reading", foreign)
        with pytest.raises(PaperRuntimeQualificationError) as rejected:
            _call_clock(ctx)
        assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"
        assert foreign_calls == []

    with monkeypatch.context() as scope:
        scope.setattr(clock, "_monotonic", lambda: 0.0)
        with pytest.raises(PaperRuntimeQualificationError) as rejected:
            _call_clock(ctx)
        assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"

    from aq_next.paper_runtime_resources import _resolve_clock_source

    with monkeypatch.context() as scope:
        scope.setattr(
            clock, "_source",
            _resolve_clock_source("PAPER-DEFAULT-CLOCK"),
        )
        with pytest.raises(PaperRuntimeQualificationError) as rejected:
            _call_clock(ctx)
        assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY"

    future = datetime.now(timezone.utc) + timedelta(days=1)
    with monkeypatch.context() as scope:
        scope.setattr(owner, "_clock_floor", (future, future + timedelta(seconds=1)))
        with pytest.raises(PaperRuntimeQualificationError) as rejected:
            _call_clock(ctx)
        assert rejected.value.code == "PAPER_TRUSTED_CLOCK_ROLLBACK"

    owner.retire()
    with pytest.raises(PaperRuntimeQualificationError) as rejected:
        _call_clock(ctx)
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_RESOURCES_CLOSED"


def test_daily_config7_accepts_strict_extra_bindings_and_rejects_malformed_entries(
    daily_owner,
):
    ctx = daily_owner
    row = _execution_row(ctx)
    assert row.state == "VERIFIED"

    policy, calendar_id, days = _register_extra_binding(ctx)
    state = ctx["application"]._runtime._ledger.snapshot()
    expected = _verified("execution_policy", {
        "policy_manifest": ctx["body"]["daily_execution_bundle"]["policy_manifest"],
        "calendar_bindings": state["calendar_bindings"],
        "account_id": ctx["body"]["account_id"],
    })
    row = _execution_row(ctx)
    assert row == expected and row.state == "VERIFIED"

    valid_state = ctx["application"]._runtime._ledger.snapshot()
    def bad_policy(bound):
        bound["policy_bindings"][policy.policy_id] = "{not-json"

    _rewrite_state(ctx["profile"], ctx["lease"], bad_policy)
    row = _execution_row(ctx)
    assert row.state == "INVALID"
    assert row.reason_code == "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH"

    # Restore the valid state row before testing the calendar validator.
    _rewrite_state(ctx["profile"], ctx["lease"], lambda bound: bound.update(
        policy_bindings=dict(valid_state["policy_bindings"]),
        calendar_bindings=dict(valid_state["calendar_bindings"]),
    ))
    row = _execution_row(ctx)
    assert row.state == "VERIFIED"

    def bad_calendar(bound):
        bound["calendar_bindings"][calendar_id] = [days[0], days[0]]

    _rewrite_state(ctx["profile"], ctx["lease"], bad_calendar)
    row = _execution_row(ctx)
    assert row.state == "INVALID"
    assert row.reason_code == "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH"


def test_config6_keeps_single_binding_len_one_behavior(
    tmp_path, monkeypatch,
):
    from test_paper_application_config6_static_open import _make_account

    def no_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", no_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "daily-scope-config6",
    )
    try:
        bootstrap.open_paper_application(command_key="daily-scope-config6-open")
        bootstrap.bind_execution_policy(command_key="daily-scope-config6-bind")
        application = bootstrap.paper_application
        resources = bootstrap._paper_resources
        owner = resources._runtime_qualification_owner
        row = next(
            row for row in owner._checked_dependencies(
                resources=resources, profile_lease=lease,
                execution_policy=application.spec.policy,
            )
            if row.key == "execution_policy"
        )
        assert row.state == "VERIFIED"

        ledger = application._runtime._ledger
        extra = _simple_extra_policy(application.spec.policy)
        extra_calendar = "DAILY-SCOPE-CONFIG6-EXTRA"
        ledger.policies[extra.policy_id] = extra
        ledger.calendars[extra_calendar] = list(application.spec.calendar_days)
        before = ledger.snapshot()
        ledger.bind_execution_policy(
            "daily-scope-config6-extra", before["version"], policy=extra,
            calendar_id=extra_calendar,
            calendar_days=list(application.spec.calendar_days),
        )
        row = next(
            row for row in owner._checked_dependencies(
                resources=resources, profile_lease=lease,
                execution_policy=application.spec.policy,
            )
            if row.key == "execution_policy"
        )
        assert row.state == "INVALID"
        assert row.reason_code == "PAPER_RUNTIME_QUALIFICATION_POLICY_MISMATCH"
    finally:
        bootstrap.close()
        lease.close()
        _lease_support.clear()
