"""Original local Ledger/Scheduler proofs without an App or Bootstrap instance."""
from contextlib import closing
from copy import deepcopy
from dataclasses import replace
import hashlib
import sqlite3
from types import MethodType, SimpleNamespace

import pytest

from aq_next import daily_scope_source as source
from aq_next.daily_scope_binding import parse_daily_scope_task_binding
from aq_next.daily_scope_lineage import DailyScopeLineageError, root_daily_scope_version
from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_application import PaperApplication
from aq_next.persistence.ledger import PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease
from test_daily_scope_exit_order import _accept_exit, _build_bind_exit, _create_held_lot
from test_daily_scope_order import (
    ROOT_DECISION, ROOT_TARGET, _bind_root_risk_variant, _publish_calendar_scope, _resolve, _terms,
)
from test_daily_scope_order_ledger_cut import _accept, scope_order_env
from test_daily_scope_preparation import _calendar_proposal


def _inert_host(env, monkeypatch):
    """Stub only entry ownership; execute the actual selector and closure reads."""
    runtime = SimpleNamespace(_ledger=env.ledger, _snapshot_store=env.store)
    resources = SimpleNamespace(snapshot_store=env.store)
    host = SimpleNamespace(
        _runtime=runtime, _scheduler=env.scheduler, _spec=env.spec,
        _closed=False, _closing=False, _profile_lease=env.lease,
        _runtime_qualification_resources=resources, _profile_operation=env.lease.operation,
    )
    host._resolve_daily_scope_order_context = MethodType(
        PaperApplication._resolve_daily_scope_order_context, host,
    )
    owner, factory, qualification = object(), object(), object()

    def entry(entered_owner, entered_resources, entered_host):
        assert entered_owner is owner and entered_resources is resources and entered_host is host
        return factory, qualification, env.lease

    monkeypatch.setattr(source, "_owner_graph", entry)
    return owner, resources, host


def _count_reads(env, monkeypatch):
    loads, folds = [], []
    load = PaperLedgerStore._load.__func__
    verify = env.scheduler._verify_db

    def ledger_load(cls, db, **options):
        assert db.in_transaction and db.execute("PRAGMA query_only").fetchone() == (1,)
        loads.append(True)
        return load(cls, db, **options)

    def scheduler_fold(db):
        result = verify(db)
        folds.append(result["head"])
        return result

    monkeypatch.setattr(PaperLedgerStore, "_load", classmethod(ledger_load))
    monkeypatch.setattr(env.scheduler, "_verify_db", scheduler_fold)
    return loads, folds


def _selection_args(env, order_id):
    before, scheduler = env.ledger.snapshot(), env.scheduler._read_verified()
    return dict(
        ledger=env.ledger, scheduler=env.scheduler, store=env.store, lease=env.lease,
        root_spec=env.spec, context=_resolve(env, order_id), before_book=before,
        before_scheduler=scheduler, allow_singleton=True,
    )


def test_paused_singleton_order_retains_original_proof_with_fewer_full_reads(scope_order_env, monkeypatch):
    env = scope_order_env
    order_id = _accept(env, "controlled-singleton-order")["order_id"]
    before = env.ledger.snapshot()
    env.ledger.control("controlled-singleton-pause", before["version"], "pause")
    env.scheduler.control("controlled-singleton-pause", "PAUSE")
    book = env.ledger.snapshot()
    verified = env.scheduler._read_verified()
    assert verified["state"]["plan_state"] == "PAUSED"
    assert len(verified["manifests"]) == 1 and book["orders"][order_id]["state"] == "ACCEPTED"
    owner, resources, host = _inert_host(env, monkeypatch)
    with monkeypatch.context() as tap:
        loads, folds = _count_reads(env, tap)
        spec, _, _, lease, context, digest, version, head = source._order_owners(owner, resources, host, order_id)
    assert (len(loads), len(folds)) == (9, 7), (len(loads), len(folds))
    assert (lease, version, head) == (env.lease, book["version"], verified["head"])
    assert context.scope.record() == root_daily_scope_version(env.spec).record()
    assert spec.policy is context.scope.policy is context.execution_policy is env.spec.policy
    assert spec.schedule == env.spec.schedule and digest
    assert env.ledger.snapshot() == book and env.scheduler._read_verified()["head"] == head


@pytest.mark.parametrize("change", ["head", "book"])
def test_original_closing_fences_still_refuse_real_interleaved_changes(scope_order_env, monkeypatch, change):
    env = scope_order_env
    order_id = _accept(env, "controlled-root-close-fence")["order_id"]
    owner, resources, host = _inert_host(env, monkeypatch)
    check_binding = source._selected_binding
    before = env.ledger.snapshot()
    head = env.scheduler._read_verified()["head"]

    def ready_then_change(app, spec):
        check_binding(app, spec)
        if change == "head":
            env.scheduler.control("controlled-moved-head", "PAUSE")
        else:
            env.ledger.cancel("controlled-cancel-after-scope", before["version"], order_id)

    monkeypatch.setattr(source, "_selected_binding", ready_then_change)
    with pytest.raises(source.DailyScopeSourceViewError, match="PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"):
        source._order_owners(owner, resources, host, order_id)
    assert (env.ledger.snapshot() == before) == (change == "head")
    assert (env.scheduler._read_verified()["head"] == head) == (change == "book")


@pytest.mark.parametrize("disagreement", ["manifest digest", "active identity type", "preset reservation"])
def test_noncanonical_initial_fold_uses_full_proof(scope_order_env, monkeypatch, disagreement):
    env = scope_order_env
    order_id = _accept(env, "controlled-root-digest")["order_id"]
    args = _selection_args(env, order_id)
    prior = deepcopy(args["before_scheduler"])
    key, (schedule, digest) = next(iter(prior["manifests"].items()))
    # No write or replacement of the freshly verified native fold. A detached
    # disagreeing initial description cannot satisfy the exact manifest cut.
    if disagreement == "manifest digest":
        wrong = "0" * 64 if digest != "0" * 64 else "1" * 64
        prior["manifests"][key] = (schedule, wrong)
    elif disagreement == "active identity type":
        assert prior["state"]["manifest_version"] == 1
        prior["state"]["manifest_version"] = True
    else:
        prior["preset_activations"] = [("irrelevant to thin proof", {}, {})]
    with monkeypatch.context() as tap:
        loads, folds = _count_reads(env, tap)
        found, verified, proof = source._order_scope_schedule(**{**args, "before_scheduler": prior})
    assert found == schedule and proof is None
    assert verified["head"] == prior["head"] and verified["manifests"][key][1] == digest
    # A digest disagreement needs one fresh comparison; known ambiguity does
    # not. In both cases the two verified fallback folds still run.
    assert (len(loads), len(folds)) == (2, 3 if disagreement == "manifest digest" else 2)


def test_final_fold_refuses_changed_manifest_bytes_even_at_same_head(scope_order_env, monkeypatch):
    env = scope_order_env
    order_id = _accept(env, "controlled-root-final-manifest")["order_id"]
    owner, resources, host = _inert_host(env, monkeypatch)
    check_binding = source._selected_binding
    before = env.scheduler._read_verified()
    assert not before["tasks"]
    key, (schedule, digest) = next(iter(before["manifests"].items()))
    replacement = replace(schedule, max_lateness_seconds=schedule.max_lateness_seconds + 1)
    encoded = canonical(replacement.body())

    def ready_then_tamper(app, spec):
        check_binding(app, spec)
        # Only this disposable Scheduler's manifest table is corrupted. The
        # table's own checksum is coherent, while its event head stays put.
        with closing(sqlite3.connect(env.scheduler.path)) as db, db:
            row = db.execute(
                "UPDATE manifests SET body=?,digest=? WHERE schedule_id=? AND version=? AND digest=?",
                (encoded, hashlib.sha256(encoded.encode("utf-8")).hexdigest(), *key, digest),
            )
            assert row.rowcount == 1
        after = env.scheduler._read_verified()
        assert after["head"] == before["head"] and after["manifests"][key][0] == replacement

    monkeypatch.setattr(source, "_selected_binding", ready_then_tamper)
    with pytest.raises(source.DailyScopeSourceViewError, match="PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"):
        source._order_owners(owner, resources, host, order_id)


def test_existing_successor_rechecks_linked_bytes_even_for_the_old_root_order(scope_order_env, monkeypatch):
    env = scope_order_env
    order_id = _accept(env, "controlled-old-root-with-successor")["order_id"]
    root = root_daily_scope_version(env.spec)
    draft = _publish_calendar_scope(
        env, command_key="controlled-singleton-successor-fallback",
        calendar=_calendar_proposal(
            current_id=root.calendar_id, items=("2026-11-04", "2026-11-05", "2026-11-06"), version_hex="a",
        ),
    )
    args = _selection_args(env, order_id)
    assert args["context"].scope.binding_json is None
    assert len(args["before_scheduler"]["manifests"]) == 2
    with monkeypatch.context() as tap:
        loads, folds = _count_reads(env, tap)
        schedule, verified, proof = source._order_scope_schedule(**args)
    assert schedule == env.spec.schedule and verified["head"] == args["before_scheduler"]["head"]
    assert proof is None and (len(loads), len(folds)) == (2, 2)

    ref = parse_daily_scope_task_binding(draft.binding_json)["calendar_proposal_ref"]
    path = env.store._disclosure_object_path("artifacts", ref.rsplit(":", 1)[1], suffix="", create=False)
    raw = path.read_bytes()
    changed = raw.replace(b'"source_digest":"' + b"0" * 64, b'"source_digest":"' + b"d" * 64)
    assert len(changed) == len(raw) and changed != raw
    path.write_bytes(changed)
    with pytest.raises(DailyScopeLineageError) as refusal:
        source._order_scope_schedule(**args)
    assert refusal.value.code == "DAILY_SCOPE_LINEAGE_INVALID"
    assert env.scheduler._read_verified()["head"] == verified["head"]
    assert env.ledger.snapshot() == args["before_book"]


@pytest.mark.parametrize("variant", ["risk variant", "held exit"])
def test_singleton_with_different_execution_policy_keeps_full_lineage(scope_order_env, monkeypatch, variant):
    env = scope_order_env
    if variant == "held exit":
        root, buy_order_id, *_ = _create_held_lot(env)
        policy, _ = _build_bind_exit(
            env, origin_order_ids=(buy_order_id,), base_scope=root, original_daily_policy=root.policy,
            current_risk_policy=root.policy, policy_id="controlled-no-thin-held-exit",
        )
        order_id = _accept_exit(
            env, policy=policy, calendar_id=root.calendar_id, trading_days=root.trading_days,
            key="controlled-no-thin-held-exit-accept",
        )
    else:
        policy = _bind_root_risk_variant(env)
        terms = _terms(
            policy, calendar_id=env.spec.calendar_id, trading_days=env.spec.calendar_days,
            decision=ROOT_DECISION, target=ROOT_TARGET,
        )
        order_id = env.ledger.accept("controlled-no-thin-risk-accept", env.ledger.snapshot()["version"], terms)["order_id"]
    args = _selection_args(env, order_id)
    assert len(args["before_scheduler"]["manifests"]) == 1
    assert args["context"].execution_policy is policy and policy is not env.spec.policy
    if variant == "held exit":
        assert args["context"].held_exit_binding_id is not None
    with monkeypatch.context() as tap:
        loads, folds = _count_reads(env, tap)
        schedule, _, proof = source._order_scope_schedule(**args)
    assert schedule == env.spec.schedule and proof is None
    assert (len(loads), len(folds)) == (2, 2)


def test_foreign_store_non_config7_and_same_bytes_wrong_policy_cannot_use_thin_proof(scope_order_env, monkeypatch, tmp_path):
    env = scope_order_env
    order_id = _accept(env, "controlled-root-owner-cases")["order_id"]
    args = _selection_args(env, order_id)
    foreign_root = tmp_path / "foreign"
    foreign_root.mkdir()
    with ProfileLease.acquire(foreign_root) as other:
        foreign = SnapshotStore(other.profile_root / "imports", profile_lease=other)
        with pytest.raises(DailyScopeLineageError, match="DAILY_SCOPE_LINEAGE_OWNER_INVALID"):
            source._order_scope_schedule(**{**args, "store": foreign})
    with pytest.raises(DailyScopeLineageError, match="DAILY_SCOPE_ROOT_INVALID"):
        source._order_scope_schedule(**{
            **args, "root_spec": replace(env.spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/6"),
        })
    policy = env.spec.policy
    clone = replace(policy)
    assert clone is not policy and clone.manifest() == policy.manifest()
    monkeypatch.setitem(env.ledger.policies, policy.policy_id, clone)
    with pytest.raises(DailyScopeLineageError, match="DAILY_SCOPE_LINEAGE_ROOT_MISMATCH"):
        source._order_scope_schedule(**args)
