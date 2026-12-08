"""CONTROLLED committed-order scope selection; no Source, READY or authority."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import fields, replace
from datetime import datetime
import json
from types import SimpleNamespace

import pytest

from aq_next.account_catalog import AccountCatalog
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.snapshots import SnapshotStore
from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_lineage import (
    read_daily_scope_lineage,
    root_daily_scope_version,
)
from aq_next.daily_scope_order import (
    DailyScopeOrderContext,
    DailyScopeOrderContextError,
    resolve_daily_scope_order_context,
)
from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import (
    _preset_policy_risk_terms,
    _preset_risk_policy_id,
    inspect_account_configuration,
    save_account_configuration,
)
from aq_next.paper_application import spec_from_account_configuration
from aq_next.paper_profile import policy_binding_digest
from aq_next.paper_scheduler import PaperScheduler
from aq_next.persistence.ledger import (
    ClockReading,
    PaperLedgerStore,
    canonical,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_daily_account_config import request as daily_configuration
from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


ROOT_DECISION = "2026-11-03T16:00:00+08:00"
ROOT_TARGET = "2026-11-04"
SCOPED_DECISION = "2026-11-04T16:00:00+08:00"
SCOPED_TARGET = "2026-11-05"


class ControlledClock:
    provider_id = "CONTROLLED_DAILY_SCOPE_ORDER_CLOCK"
    value = "2026-11-03T16:30:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, self.provider_id)

    commit_reading = __call__


@pytest.fixture
def scope_order_env(tmp_path):
    catalog = AccountCatalog(tmp_path / "daily-scope-order-catalog")
    created = catalog.create_account(
        name="CONTROLLED daily scope order",
        initial_cash="100000.00",
        command_key="daily-scope-order-create",
    )
    profile = catalog.profile_path(created["account_id"])
    lease = _lease_support.open_for(profile)
    scheduler = None
    try:
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        route, _config = _controlled_model_binding(profile, profile_lease=lease)
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        payload = daily_configuration(created["account_id"], routes=routes)
        payload["data_binding_id"] = "EFINANCE"
        save_account_configuration(
            profile,
            profile_lease=lease,
            command_key="daily-scope-order-save",
            configuration=payload,
        )
        assemble_account_siblings(
            profile, lease, command_key="daily-scope-order-assemble",
        )
        configuration = inspect_account_configuration(profile)["configuration"]
        spec = spec_from_account_configuration(
            configuration,
            **{
                name: configuration[name]
                for name in (
                    "model_grant_id",
                    "model_grant_version",
                    "model_account_id",
                    "model_name",
                    "model_provider_id",
                )
            },
        )
        clock = ControlledClock()
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3",
            policies={spec.policy.policy_id: spec.policy},
            calendars={spec.calendar_id: tuple(spec.calendar_days)},
            profile_lease=lease,
            clock=clock,
        )
        ledger.bind_execution_policy(
            "daily-scope-order-root-bind",
            ledger.snapshot()["version"],
            policy=spec.policy,
            calendar_id=spec.calendar_id,
            calendar_days=tuple(spec.calendar_days),
        )
        ledger.control(
            "daily-scope-order-start",
            ledger.snapshot()["version"],
            "resume",
        )
        scheduler = PaperScheduler.open(
            profile,
            profile_lease=lease,
            runner=lambda _task: {},
        )
        store = SnapshotStore(profile / "imports", profile_lease=lease)
        yield SimpleNamespace(
            profile=profile,
            lease=lease,
            spec=spec,
            ledger=ledger,
            scheduler=scheduler,
            store=store,
            clock=clock,
        )
    finally:
        if scheduler is not None:
            scheduler.close()
        _lease_support.clear()


def _resolve(env, order_id, *, root_spec=None):
    return resolve_daily_scope_order_context(
        ledger=env.ledger,
        scheduler=env.scheduler,
        snapshot_store=env.store,
        root_spec=env.spec if root_spec is None else root_spec,
        order_id=order_id,
    )


def _terms(policy, *, calendar_id, trading_days, decision, target):
    return daily_order_terms(
        policy,
        instrument_id="CN.SH.600000",
        side="BUY",
        quantity=100,
        target_date=target,
        decision_at=decision,
        knowledge_cutoff=decision,
        trading_days=trading_days,
        calendar_id=calendar_id,
        strategy_id="controlled-daily-scope-order",
        limit_price="10.00",
    )


def _accept(env, *, key, policy, calendar_id, trading_days, decision, target):
    terms = _terms(
        policy,
        calendar_id=calendar_id,
        trading_days=trading_days,
        decision=decision,
        target=target,
    )
    return env.ledger.accept(
        key,
        env.ledger.snapshot()["version"],
        terms,
    )["order_id"]


def _current_scope(env):
    return read_daily_scope_lineage(
        scheduler=env.scheduler,
        ledger=env.ledger,
        store=env.store,
        root_spec=env.spec,
    ).current


def _publish_calendar_scope(
    scope_order_env, *, calendar, universe=None, command_key,
):
    env = scope_order_env
    current = _current_scope(env)
    draft = prepare_daily_scope_task_draft(
        env.store,
        account_id=env.spec.account_id,
        configuration_digest=env.spec.account_configuration_digest,
        parent_scope_id=current.scope_id,
        parent_policy=current.policy,
        calendar_id=current.calendar_id,
        trading_days=current.trading_days,
        universe_id=current.universe_id,
        schedule=current_schedule(env),
        proposals=_proposals(current.policy, calendar=calendar, universe=universe),
    )
    _register_and_bind(
        env.ledger,
        draft.policy_draft.policy,
        draft.policy_draft.calendar_id,
        draft.policy_draft.trading_days,
        command_key=command_key + ":bind",
    )
    env.scheduler.install_manifest(command_key + ":install", draft.schedule)
    return draft


def _publish_universe_scope(
    scope_order_env, *, items, command_key, version_hex,
):
    env = scope_order_env
    current = _current_scope(env)
    universe = _universe_proposal(
        current.policy,
        current_id=current.universe_id,
        items=items,
        version_hex=version_hex,
    )
    draft = prepare_daily_scope_task_draft(
        env.store,
        account_id=env.spec.account_id,
        configuration_digest=env.spec.account_configuration_digest,
        parent_scope_id=current.scope_id,
        parent_policy=current.policy,
        calendar_id=current.calendar_id,
        trading_days=current.trading_days,
        universe_id=current.universe_id,
        schedule=current_schedule(env),
        proposals=_proposals(current.policy, calendar=None, universe=universe),
    )
    _register_and_bind(
        env.ledger,
        draft.policy_draft.policy,
        draft.policy_draft.calendar_id,
        draft.policy_draft.trading_days,
        command_key=command_key + ":bind",
    )
    env.scheduler.install_manifest(command_key + ":install", draft.schedule)
    return draft


def current_schedule(env):
    verified = env.scheduler._read_verified()
    key = (verified["state"]["schedule_id"], verified["state"]["manifest_version"])
    return verified["manifests"][key][0]


def _bind_root_risk_variant(env):
    root = root_daily_scope_version(env.spec)
    manifest = deepcopy(root.policy.manifest())
    lots, _cash, months = _preset_policy_risk_terms(manifest)
    risk_id = _preset_risk_policy_id(
        base_policy_id=root.policy.policy_id,
        base_policy_digest=policy_binding_digest(manifest),
        max_position_lots=lots,
        max_cash_fraction="0.10",
        minimum_listing_calendar_months=months,
    )
    manifest["policy_id"] = risk_id
    manifest["max_cash_fraction"] = "0.10"
    risk_policy = paper_default_policy_from_manifest(json.loads(canonical(manifest)))
    _register_and_bind(
        env.ledger,
        risk_policy,
        root.calendar_id,
        root.trading_days,
        command_key="controlled-daily-scope-order-risk-bind",
    )
    assert risk_id in env.ledger.policies
    assert risk_id in env.ledger.snapshot()["policy_bindings"]
    return env.ledger.policies[risk_id]


def _state_snapshot(env):
    verified = env.scheduler._read_verified()
    return (
        canonical(env.ledger.snapshot()),
        canonical({
            "head": verified["head"],
            "state": verified["state"],
            "tasks": verified["tasks"],
        }),
        env.store._profile_lease is env.lease,
    )


def test_root_risk_and_earlier_scoped_orders_stay_frozen_after_later_publications(
    scope_order_env,
):
    env = scope_order_env
    root = root_daily_scope_version(env.spec)
    root_order = _accept(
        env,
        key="controlled-order-root",
        policy=root.policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    risk_policy = _bind_root_risk_variant(env)
    risk_order = _accept(
        env,
        key="controlled-order-root-risk",
        policy=risk_policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    env.ledger.cancel(
        "controlled-order-risk-cancel",
        env.ledger.snapshot()["version"],
        risk_order,
    )

    root_before = _resolve(env, root_order)
    assert [field.name for field in fields(DailyScopeOrderContext)] == [
        "order_id", "scope", "execution_policy", "calendar_id",
        "trading_days", "root_configuration_digest",
    ]
    assert root_before.scope.scope_id == root.scope_id
    assert root_before.scope.binding_json is None
    assert root_before.scope.policy is root.policy
    assert root_before.execution_policy is root.policy
    assert root_before.calendar_id == root.calendar_id
    assert root_before.trading_days == root.trading_days
    assert root_before.root_configuration_digest == (
        env.spec.account_configuration_digest
    )
    assert not hasattr(root_before, "ready")
    assert not hasattr(root_before, "source_authority")

    first = _publish_calendar_scope(
        scope_order_env,
        calendar=_calendar_proposal(
            current_id=root.calendar_id,
            items=("2026-11-04", "2026-11-05", "2026-11-06"),
            version_hex="a",
        ),
        command_key="controlled-order-scope-one",
    )
    env.clock.value = SCOPED_DECISION
    scoped_order = _accept(
        env,
        key="controlled-order-scoped",
        policy=first.policy_draft.policy,
        calendar_id=first.policy_draft.calendar_id,
        trading_days=first.policy_draft.trading_days,
        decision=SCOPED_DECISION,
        target=SCOPED_TARGET,
    )

    second = _publish_calendar_scope(
        scope_order_env,
        calendar=_calendar_proposal(
            current_id=first.policy_draft.calendar_id,
            items=("2026-11-05", "2026-11-06", "2026-11-09"),
            version_hex="c",
        ),
        command_key="controlled-order-scope-two",
    )
    assert second.binding_json != first.binding_json

    root_after = _resolve(env, root_order)
    scoped = _resolve(env, scoped_order)
    risk_historical = _resolve(env, risk_order)

    assert root_after.scope.scope_id == root_before.scope.scope_id
    assert root_after.scope.binding_json is None
    assert root_after.execution_policy is root.policy
    assert scoped.scope.binding_json == first.binding_json
    assert scoped.scope.parent_scope_id == root.scope_id
    assert scoped.execution_policy is first.policy_draft.policy
    assert scoped.calendar_id == first.policy_draft.calendar_id
    assert scoped.trading_days == first.policy_draft.trading_days
    assert scoped.scope.symbols == root.symbols
    assert risk_historical.scope.scope_id == root.scope_id
    assert risk_historical.execution_policy is risk_policy
    assert risk_historical.scope.policy is root.policy
    assert env.ledger.snapshot()["orders"][risk_order]["state"] == "CANCELLED"


def test_ambiguous_scope_versions_and_foreign_or_missing_orders_refuse_without_writes(
    scope_order_env,
):
    env = scope_order_env
    root = root_daily_scope_version(env.spec)
    order_id = _accept(
        env,
        key="controlled-order-ambiguous-origin",
        policy=root.policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )

    first = _publish_universe_scope(
        scope_order_env,
        items=("000001.SZ", "600000.SH", "688001.SH"),
        command_key="controlled-ambiguous-a",
        version_hex="a",
    )
    second = _publish_universe_scope(
        scope_order_env,
        items=("600000.SH", "600001.SH"),
        command_key="controlled-ambiguous-b",
        version_hex="b",
    )
    third = _publish_universe_scope(
        scope_order_env,
        items=("600000.SH",),
        command_key="controlled-ambiguous-c",
        version_hex="c",
    )
    assert len({first.record()["scope_id"], second.record()["scope_id"], third.record()["scope_id"]}) == 3

    before = _state_snapshot(env)
    with pytest.raises(DailyScopeOrderContextError) as ambiguous:
        _resolve(env, order_id)
    assert ambiguous.value.code == "DAILY_SCOPE_ORDER_SCOPE_AMBIGUOUS"

    for bad_id in ("", "O-" + "0" * 24, object()):
        with pytest.raises(DailyScopeOrderContextError) as refusal:
            _resolve(env, bad_id)
        assert refusal.value.code in {
            "DAILY_SCOPE_ORDER_ID_INVALID",
            "DAILY_SCOPE_ORDER_NOT_FOUND",
        }

    foreign_root = replace(env.spec, account_configuration_digest="a" * 64)
    with pytest.raises(ValueError) as foreign_root_refusal:
        _resolve(env, order_id, root_spec=foreign_root)
    assert getattr(foreign_root_refusal.value, "code", None) == (
        "DAILY_SCOPE_ORDER_ROOT_INVALID"
    )

    foreign_profile = env.profile.parent / "foreign-daily-scope-order-lease"
    foreign_profile.mkdir(exist_ok=True)
    foreign_lease = ProfileLease.acquire(foreign_profile)
    original_lease = env.scheduler._profile_lease
    try:
        env.scheduler._profile_lease = foreign_lease
        with pytest.raises(DailyScopeOrderContextError) as foreign:
            _resolve(env, order_id)
        assert foreign.value.code == "DAILY_SCOPE_ORDER_OWNER_INVALID"
    finally:
        env.scheduler._profile_lease = original_lease
        foreign_lease.close()

    assert _state_snapshot(env) == before


def test_unbound_registered_policy_is_refused_on_the_actual_persisted_ledger(
    scope_order_env,
):
    env = scope_order_env
    root = root_daily_scope_version(env.spec)
    risk_policy = _bind_root_risk_variant(env)
    order_id = _accept(
        env,
        key="controlled-order-unbound-registry",
        policy=risk_policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    before = _state_snapshot(env)

    original = env.ledger
    subset = PaperLedgerStore(
        original.path,
        policies={root.policy.policy_id: root.policy},
        calendars={root.calendar_id: root.trading_days},
        profile_lease=original.profile_lease,
        clock=original.clock,
    )
    assert risk_policy.policy_id not in subset.policies
    with pytest.raises(DailyScopeOrderContextError) as refusal:
        resolve_daily_scope_order_context(
            ledger=subset,
            scheduler=env.scheduler,
            snapshot_store=env.store,
            root_spec=env.spec,
            order_id=order_id,
        )
    assert refusal.value.code == "DAILY_SCOPE_ORDER_POLICY_UNBOUND"
    assert canonical(subset.snapshot()) == before[0]
    assert _state_snapshot(env) == before
