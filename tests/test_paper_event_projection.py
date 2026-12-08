"""CONTROLLED local source -> view -> recovery; never natural Paper UAT."""
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
import json
import hashlib
import sqlite3
from threading import Event, Thread
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.event_projection import PaperEventProjection
from aq_next.execution.risk_event_stream import RiskEventStream, RiskEventStreamError
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.persistence.ledger import LedgerError
from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.research.graph_records import GraphResearchRecordStore
from aq_next.research.team_records import TeamRecordStore, _create_expected_team_schema
from aq_next.web import handler_for_bootstrap
from test_graph_records import _record
from test_ledger_partial_fills import (
    ControlledPolicy as PartialControlledPolicy,
    DAY_1 as PARTIAL_DAY_1,
    accept as partial_accept,
    confirm as partial_confirm,
    event_for as partial_event_for,
    make_store as make_partial_store,
    terms as partial_terms,
)
from test_ledger_round_quota import accept, admission
from test_paper_risk_chain_b import bind, save
from test_paper_risk_next_day import halt_test_pump, recovery_host, trigger
from test_paper_scheduler import _new, _clock as scheduler_clock
from test_research_now_route import started
from test_research_team_records import _role_record, _run_record
from test_risk_gate_hook_coordinator import manual_env, manual_order
from test_transaction_ledger import make, terms, evidence


@contextmanager
def component_projection(tmp_path, *, isolated_profile_lease_factory, partial=False):
    """Actual source owners; the fee/clock/calendar are explicitly SYNTHETIC."""
    profile, lease, scheduler, _ = _new(tmp_path)
    ledger, clock = (make_partial_store(profile, profile_lease=lease) if partial
                     else make(profile, profile_lease=lease))
    coordinator = PaperCoordinator(
        ledger, profile / "jobs.sqlite3", profile_lease=lease
    )
    policy = RiskPolicyStore(profile / "paper-risk.sqlite3", profile_lease=lease)
    locks = RiskLockStore(policy.path, profile_lease=lease)
    team, graph = TeamRecordStore(profile, profile_lease=lease), GraphResearchRecordStore(profile, profile_lease=lease)
    stream = RiskEventStream(policy.path, profile_lease=lease)
    projection = PaperEventProjection(stream, account_id=ledger.snapshot()["account_id"], ledger=ledger,
        scheduler=scheduler, coordinator=coordinator, policies=policy, locks=locks, team=team, graph=graph,
        operation_guard=lease.operation)
    try:
        yield projection, ledger, clock, scheduler, policy, locks, team, graph
    finally:
        scheduler.close()
        lease.close()


def reopened_projection(p, *, ledger, scheduler, policies, locks, team, graph):
    coordinator = next(read.__self__ for source, read, _project in p._sources
                       if source == "coordinator.jobs/v1")
    stream = RiskEventStream(p.stream.path, profile_lease=p.stream._profile_lease)
    return PaperEventProjection(
        stream, account_id=p.account_id, ledger=ledger, scheduler=scheduler,
        coordinator=coordinator, policies=policies, locks=locks, team=team,
        graph=graph, operation_guard=p._operation_guard,
    )


def drain_projection(projection, *, limit=2):
    for _ in range(100):
        state = projection.catch_up(limit=limit)
        assert state["code"] is None, state
        if not state["has_more"]:
            return state
    raise AssertionError("bounded projection did not reach its current source heads")


def events(projection, kind=None):
    state = projection.catch_up()
    assert state["code"] is None, state
    return projection.stream.query(filters={"event_type": kind} if kind else None)["events"]


def test_real_ledger_receipts_preserve_past_accept_replace_cancel_and_actual_fee(tmp_path, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, clock, *_):
        first, _ = accept(ledger, "first")
        t = terms(quantity=50)
        replacement = ledger.replace("replace", ledger.snapshot()["version"], first["order_id"], t, risk_admission=admission(ledger, t))
        ledger.cancel("cancel", ledger.snapshot()["version"], replacement["order_id"])
        filled, _ = accept(ledger, "filled")
        clock.value = "2026-09-15T16:01:00+08:00"
        receipt = ledger.confirm("actual-fee", ledger.snapshot()["version"], filled["order_id"], evidence(terms()))
        before = ledger.snapshot()
        accepted = events(p, "ORDER_ACCEPTED")
        assert {e["payload"]["order_key"] for e in accepted} == {first["order_id"], filled["order_id"]}
        assert before["orders"][first["order_id"]]["state"] == "REPLACED"
        replaced = events(p, "ORDER_REPLACED")[0]
        assert replaced["payload"]["replaced_order_key"] == first["order_id"]
        assert events(p, "ORDER_CANCELED")[0]["payload"]["order_key"] == replacement["order_id"]
        fill = events(p, "FILL_RECORDED")[0]
        assert fill["payload"]["fee"] == receipt["result"]["fees"] == "5.00"
        assert fill["payload"]["price"] == receipt["result"]["price"] == "10.00"
        assert fill["references"]["fill_id"] == "actual-fee"
        assert all(e["payload"]["reservation_key"] != "actual-fee" for e in events(p, "QUOTA_RESERVATION_RELEASED"))
        assert fill["time_basis"] == "LEGACY_TIME_UNCLASSIFIED"
        assert accepted[0]["time_basis"] == "TRUSTED_RECEIPT"
        assert all(e["digest"] and e["source_seq"] and e["cache_integrity"] == "VERIFIED" for e in accepted)
        assert ledger.snapshot() == before


@pytest.mark.parametrize("late", [False, True])
def test_pending_and_unverified_receipts_never_project_financial_success(tmp_path, late, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, clock, *_):
        def crash(stage):
            if stage == "after_commit":
                raise RuntimeError("LOST_RECEIPT")
        ledger.fault = crash
        with pytest.raises(RuntimeError, match="LOST_RECEIPT"):
            accept(ledger, "unknown")
        if late:
            ledger.fault = lambda *_: None
            clock.value = "2026-09-15T09:16:00+08:00"
            with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
                ledger.recover_pending_durability()
        assert ledger.command_receipt("unknown")["status"] == ("UNVERIFIED" if late else "PENDING")
        rows = events(p)
        assert rows and all(e["type"] == "ERROR_RECOVERABLE" for e in rows)
        assert events(p, "ORDER_ACCEPTED") == events(p, "FILL_RECORDED") == []


def test_source_pages_rebuild_only_missing_view_tables_and_change_cache_generation(tmp_path, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, _clock, scheduler, policy, locks, team, graph):
        accept(ledger)
        policy.save(ledger.snapshot()["account_id"], 1, {"rules": {"round_max_orders": 5}}, confirmation="USER_INTENT")
        scheduler.tick(scheduler_clock("2026-09-15T09:00:01"))
        team.put_role(_role_record())
        team.put_run(_run_record())
        graph.put(_record("GRAPH_EXECUTION_FAILED"))
        original = events(p)
        generation = p.stream.query()["generation"]
        source_state = ledger.snapshot(), policy.read(ledger.snapshot()["account_id"]), locks.history(), team.list_roles(), graph.list()
        with sqlite3.connect(policy.path) as db:
            db.execute("DROP TABLE risk_events")
        # Reuse the exact Lease the component already owns: acquiring a second
        # Lease on the same root would be PROFILE_IN_USE by design.
        p.stream = RiskEventStream(policy.path, profile_lease=scheduler._profile_lease)
        rebuilt = events(p)
        assert p.stream.query()["generation"] != generation
        assert [(e["type"], e["source"], e["source_seq"], e["digest"], e["payload"], e["occurred_at"]) for e in rebuilt] == [
            (e["type"], e["source"], e["source_seq"], e["digest"], e["payload"], e["occurred_at"]) for e in original]
        assert source_state == (ledger.snapshot(), policy.read(ledger.snapshot()["account_id"]), locks.history(), team.list_roles(), graph.list())
        finish = next(e for e in rebuilt if e["type"] == "SCHEDULE_TASK_FINISHED")
        assert not any(e["type"] == "DECISION_PRODUCED" for e in rebuilt), "team summary alone must not invent another produced intent"
        assert finish["occurred_at"] is None and finish["time_basis"] == "SOURCE_TIME_UNKNOWN"
        assert next(e for e in rebuilt if e["type"] == "RESEARCH_ROLE_VIEW")["time_basis"] == "RESEARCH_RECORD"
        assert next(e for e in rebuilt if e["type"] == "RISK_POLICY_UPDATED")["payload"]["changed_fields"] is None


def test_lost_profile_lease_prevents_every_source_read_and_view_write(tmp_path, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, _clock, scheduler, *_):
        accept(ledger)
        events(p)
        before = p.stream.path.read_bytes()
        scheduler._profile_lease.close()
        state = p.catch_up()
        assert state["code"] == "PROFILE_LEASE_NOT_OWNER"
        assert all(s["code"] == "PROFILE_LEASE_NOT_OWNER" for s in state["sources"])
        # The raw store refuses the read outright; the projection wraps it.
        with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_NOT_OWNER"):
            p.stream.query()
        with pytest.raises(RiskEventStreamError, match="PROFILE_LEASE_NOT_OWNER"):
            p.query()
        # No view write reached the file, so the last verified view still stands.
        assert p.stream.path.read_bytes() == before


def test_crash_after_event_append_before_cursor_advance_replays_exactly_once(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, *_):
        accept(ledger)
        advance = p.stream.advance_projection
        def crash(source, *args):
            if source == "ledger.audit/v1":
                raise RuntimeError("CONTROLLED_VIEW_CRASH")
            return advance(source, *args)
        monkeypatch.setattr(p.stream, "advance_projection", crash)
        assert p.catch_up()["code"] == "EVENT_PROJECTION_UNAVAILABLE"
        rows = p.stream.query()["events"]
        monkeypatch.setattr(p.stream, "advance_projection", advance)
        assert events(p) == rows


def test_cache_write_failure_after_financial_commit_does_not_resend_or_undo(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, *_):
        receipt, _ = accept(ledger)
        before = ledger.snapshot(), ledger.command_receipt("buy")
        append = p.stream.append_event
        monkeypatch.setattr(p.stream, "append_event", lambda *_a, **_k: (_ for _ in ()).throw(sqlite3.OperationalError("PRIVATE_PATH")))
        assert p.catch_up()["code"] == "EVENT_PROJECTION_UNAVAILABLE"
        assert "PRIVATE_PATH" not in json.dumps(p.status)
        monkeypatch.setattr(p.stream, "append_event", append)
        assert events(p, "ORDER_ACCEPTED")[0]["payload"]["order_key"] == receipt["order_id"]
        assert (ledger.snapshot(), ledger.command_receipt("buy")) == before


@pytest.mark.parametrize("kind", ["ROLE", "RUN", "GRAPH"])
def test_record_tail_loss_is_detected_before_read_and_new_sequence_allocation(tmp_path, kind, *, isolated_profile_lease_factory):
    if kind == "GRAPH":
        store, table = GraphResearchRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)), "graph_records"
        put = store.put
        first, second, third = _record(), replace(_record(), record_id="GR-2"), replace(_record(), record_id="GR-3")
        page = lambda: store.event_facts()
    else:
        store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
        if kind == "ROLE":
            table, put = "team_role_records", store.put_role
            first, second, third = _role_record(), _role_record(record_id="TR-2"), _role_record(record_id="TR-3")
        else:
            table, put = "team_run_records", store.put_run
            first, second, third = _run_record(), _run_record(run_id="TEAMRUN-2"), _run_record(run_id="TEAMRUN-3")
        page = lambda: store.event_facts(kind)
    put(first)
    put(second)
    assert page()["head_seq"] == 2
    with sqlite3.connect(store.path) as db:
        with pytest.raises(sqlite3.IntegrityError, match="APPEND_ONLY"):
            db.execute(f"DELETE FROM {table} WHERE event_seq=2")
        db.execute(f"DROP TRIGGER trg_{table}_no_delete")  # controlled corruption in test-owned db
        db.execute(f"DELETE FROM {table} WHERE event_seq=2")
    with pytest.raises(ValueError, match="SOURCE_FACTS_INVALID"):
        page()
    with pytest.raises(ValueError, match="SOURCE_FACTS_INVALID"):
        put(third)


def test_unknown_source_time_replay_and_changed_source_identity_are_distinct(isolated_profile_lease_factory, tmp_path):
    stream = RiskEventStream(tmp_path / "risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "risk.sqlite3").parent))
    kw = dict(trading_day=None, account_id="source-account", payload={"component": "view", "recoverable_code": "RECORDED"},
              time_basis="SOURCE_TIME_UNKNOWN", occurred_at=None, digest="source-hash")
    first = stream.append_event("original", 7, "ERROR_RECOVERABLE", now=datetime(2026, 9, 15, tzinfo=timezone.utc), **kw)
    replay = stream.append_event("original", 7, "ERROR_RECOVERABLE", now=datetime(2026, 9, 16, tzinfo=timezone.utc), **kw)
    assert replay["event_id"] == first["event_id"] and replay["deduplicated"]
    row = stream.query()["events"][0]
    assert row["occurred_at"] is None and row["trading_day"] is None
    with pytest.raises(RiskEventStreamError, match="EVENT_SOURCE_CONFLICT"):
        stream.append_event("original", 7, "ERROR_RECOVERABLE", **dict(kw, digest="different-source-hash"))


@pytest.mark.parametrize("corruption", ["payload", "tail"])
def test_cache_corruption_is_visible_instead_of_empty_success(isolated_profile_lease_factory, tmp_path, corruption):
    stream = RiskEventStream(tmp_path / "risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "risk.sqlite3").parent))
    stream.append_event("recorded", 1, "ERROR_RECOVERABLE", trading_day=None, account_id="account", payload={"component": "view"})
    with sqlite3.connect(stream.path) as db:
        db.execute("UPDATE risk_events SET payload_json='{}'" if corruption == "payload" else "DELETE FROM risk_events")
    with pytest.raises(RiskEventStreamError, match="EVENT_CACHE_INVALID"):
        stream.query()


def test_deep_nested_secrets_never_enter_cache_or_api_view(isolated_profile_lease_factory, tmp_path):
    stream = RiskEventStream(tmp_path / "risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "risk.sqlite3").parent))
    result = stream.append_event("original", 1, "RISK_BLOCKED", trading_day=None, account_id="account", payload={
        "metrics": {"nested": [{"api_key": "private_value", "deeper": {"authorization": "private_header", "safe": "ok"}}]},
        "thresholds": {"system_prompt": "private_prompt", "safe": "10"}})
    assert stream.dropped_key_count == 3
    assert result["deduplicated"] is False
    rendered = json.dumps(stream.query())
    with sqlite3.connect(stream.path) as db:
        stored = db.execute("SELECT payload_json FROM risk_events").fetchone()[0]
    for text in (rendered, stored):
        assert all(secret not in text for secret in ("api_key", "private_value", "authorization", "private_header", "system_prompt", "private_prompt"))


def test_actual_next_day_lock_phase_receipts_survive_reopen_and_remain_distinct(tmp_path):
    with recovery_host(tmp_path) as (app, clock, hub):
        lock = trigger(hub, "R11")
        clock.value = "2026-09-16T09:59:00+08:00"
        app._risk_next_day_recheck()
        original = events(hub["event_projection"])
        phases = [e for e in original if e["type"] in {"RISK_LOCK_TRIGGERED", "RISK_LOCK_RELEASED"}]
        assert [e["type"] for e in phases] == ["RISK_LOCK_TRIGGERED", "RISK_LOCK_RELEASED"]
        assert phases[0]["payload"]["lock_id"] == phases[1]["payload"]["lock_id"] == lock["lock_id"]
        assert phases[1]["payload"]["recheck_evidence"]["released_by"] == "SYSTEM_RECOVERY"
        assert phases[1]["time_basis"] == "TRUSTED_OBSERVATION"
        first = hub["lock_store"].event_facts()
        # Reopening must reuse the application's exact Lease; a second Lease on
        # the same root is PROFILE_IN_USE by design.
        assert RiskLockStore(hub["lock_store"].path,
                             profile_lease=app._profile_lease).event_facts() == first
        assert events(hub["event_projection"]) == original


def test_initial_and_final_risk_refusals_use_existing_job_audit_without_order(tmp_path, *, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    coordinator, policies, locks, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    save(policies, ledger, rules={"net_worth_floor": {"enabled": True, "threshold": "100000"}})
    before = ledger.snapshot()
    with pytest.raises(LedgerError, match="RISK_LOCK_ACTIVE"):
        manual_order(coordinator, policy, "initial-refused")
    refusal = next(f for f in coordinator.event_facts()["rows"] if f["key"].startswith("risk-refusal:"))
    assert refusal["body"]["command_key"] == "manual-" + hashlib.sha256(b"initial-refused").hexdigest()
    assert refusal["plan"]["refusal"]["phase"] == "INITIAL_ADMISSION"
    assert ledger.snapshot() == before
    # A separate actual account for the final policy-change fence.
    directory = tmp_path / "final"
    directory.mkdir()
    ledger, policy = manual_env(directory, profile_lease=isolated_profile_lease_factory(directory))
    coordinator, policies, _locks, _ = bind(isolated_profile_lease_factory, ledger, directory)
    ledger.require_current_risk_policy = True
    ledger.risk_admission_validator = coordinator.risk_gate.validate_admission
    # Read the policy's actual account identity without a nested Ledger read
    # while the Ledger write transaction is open.
    account = ledger.snapshot()["account_id"]
    changed = False
    def race(stage):
        nonlocal changed
        if stage == "after_state" and not changed:
            changed = True
            policies.save(account, 1, {"rules": {"round_max_orders": 2}}, confirmation="USER_INTENT")
    ledger.fault = race
    with pytest.raises(LedgerError, match="RISK_POLICY_VERSION_CONFLICT"):
        manual_order(coordinator, policy, "final-refused")
    final = next(f for f in coordinator.event_facts()["rows"] if f["key"].startswith("risk-refusal:"))
    assert final["plan"]["refusal"]["phase"] == "FINAL_COMMIT"
    assert "observed_at" not in final["plan"]["refusal"]
    assert ledger.command_receipt("manual-" + hashlib.sha256(b"final-refused").hexdigest())["status"] == "ABSENT"
    assert ledger.snapshot()["orders"] == {}


def test_actual_factory_manual_receipt_reaches_projection_and_retains_real_round(tmp_path):
    with started(tmp_path, block_snapshot=True) as (bootstrap, _bench, clock, entered, finish):
        app = bootstrap.paper_application
        clock.value = "2026-09-15T10:00:01+08:00"
        app._scheduler_wake.set()
        assert entered.wait(3)
        try:
            receipt = app._runtime._coordinator.submit_manual_order(command_key="factory-buy", instrument_id="CN.SH.600000",
                side="BUY", quantity=100, limit_price="9.05", target_date="2026-09-15",
                policy_id=app.spec.policy.policy_id, calendar_id=app.spec.calendar_id)
            hub = app._risk_components
            accepted = events(hub["event_projection"], "ORDER_ACCEPTED")
            assert len(accepted) == 1 and accepted[0]["payload"]["order_key"] == receipt["order_id"]
            assert accepted[0]["round_key"] == app._scheduler.status()["last_task_key"]
            assert accepted[0]["account_id"] == app.spec.account_id
            assert accepted[0]["time_basis"] == "TRUSTED_RECEIPT"
            assert events(hub["event_projection"], "FILL_RECORDED") == []
        finally:
            finish.set()


def test_additive_record_index_preserves_legacy_payload_and_survives_vacuum(tmp_path, *, isolated_profile_lease_factory):
    record = _role_record()
    run = _run_record()
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    payload, payload_hash = store._serialize(record)
    run_payload, run_hash = store._serialize(run)
    with sqlite3.connect(store.path) as db:
        # A real legacy v1 profile always carried both base tables and neither
        # event_seq nor triggers. The stored CREATE text must be the owner's own
        # statement; a hand-written variant is a different schema and is refused.
        # The role row must name a run that is actually stored.
        _create_expected_team_schema(db, versioned=False)
        db.execute("INSERT INTO team_run_records VALUES(?,?,?,?,?,?)", (run.run_id,run.task_id,run.snapshot_hash,run_payload,run_hash,run.created_at))
        db.execute("INSERT INTO team_role_records VALUES(?,?,?,?,?,?)", (record.record_id,record.run_id,record.task_id,payload,payload_hash,record.created_at))
    first = store.event_facts("ROLE")
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT payload,payload_hash,created_at FROM team_role_records").fetchone() == (payload,payload_hash,record.created_at)
        db.execute("VACUUM")
    assert TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)).event_facts("ROLE") == first


def test_bounded_source_cursor_binds_original_record_digest(tmp_path, *, isolated_profile_lease_factory):
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    for index in range(4):
        store.put_role(_role_record(record_id=f"TR-{index}"))
    first = store.event_facts("ROLE", limit=2)
    assert first["has_more"] and len(first["rows"]) == 2 and first["cursor"]["seq"] == 2
    second = store.event_facts("ROLE", limit=2, cursor=first["cursor"])
    assert not second["has_more"] and [r["seq"] for r in second["rows"]] == [3,4]
    with pytest.raises(ValueError, match="SOURCE_FACTS_INVALID"):
        store.event_facts("ROLE", cursor=dict(first["cursor"], digest="wrong-source"))


@contextmanager
def mounted_event_http(bootstrap):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(bootstrap))
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/api/events"
    finally:
        server.shutdown()
        worker.join(3)
        server.server_close()


def _event_http(url, suffix=""):
    try:
        with urlopen(url + suffix, timeout=2) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def _risk_cache_cut(stream):
    # Observe logical schema, rows, sequence and all source cursors without
    # giving the comparison itself a cache writer or generation initializer.
    if not stream.path.exists():
        return None
    with closing(sqlite3.connect(stream.path.as_uri() + "?mode=ro", uri=True)) as db:
        return tuple(db.iterdump())


def _forbid_request_side_effects(monkeypatch, projection):
    def forbidden(*_args, **_kwargs):
        pytest.fail("cached event read must not call a source, clock or writer")

    monkeypatch.setattr(projection, "catch_up", forbidden)
    monkeypatch.setattr(projection.stream, "_init_schema", forbidden)
    monkeypatch.setattr(projection.stream, "_clock", forbidden)
    monkeypatch.setattr(projection.stream, "append_event", forbidden)
    monkeypatch.setattr(projection.stream, "advance_projection", forbidden)
    monkeypatch.setattr(projection, "_sources", tuple(
        (name, forbidden, projector) for name, _read, projector in projection._sources
    ))


def test_cached_read_does_not_create_a_missing_database(tmp_path, *, isolated_profile_lease_factory, monkeypatch):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, *_):
        assert not p.stream.path.exists()
        _forbid_request_side_effects(monkeypatch, p)
        page = p.query_cached()
        assert page["events"] == [] and page["generation"] is None
        assert page["through_event_id"] == 0
        assert page["projection"] == {
            "schema": p.VERSION, "code": None, "has_more": False, "sources": [],
            "status": "CACHE_ONLY", "source_progress": "UNKNOWN",
        }
        with pytest.raises(RiskEventStreamError, match="EVENT_CURSOR_INVALID"):
            p.query_cached(through_event_id=1, generation="absent-cut")
        assert not p.stream.path.exists()


def test_actual_bootstrap_paused_http_does_not_initialize_missing_event_namespace(tmp_path, monkeypatch):
    with started(tmp_path) as (bootstrap, _bench, _clock, _entered, _finish):
        app = bootstrap.paper_application
        halt_test_pump(app)
        app.control("cache-test-pause", "PAUSE")
        projection = app._risk_components["event_projection"]
        # Simulate a never-initialized event namespace in the profile-local
        # shared Risk DB. Policy/locks/other original tables stay untouched.
        with closing(sqlite3.connect(projection.stream.path)) as db:
            for name in ("risk_events", "event_projection_cursors", "event_projection_meta"):
                db.execute(f"DROP TABLE IF EXISTS {name}")
            db.commit()
        before = _risk_cache_cut(projection.stream)
        ledger_before = app._runtime._ledger.snapshot()
        assert app._scheduler.status()["plan_state"] == "PAUSED"

        with monkeypatch.context() as request_only, mounted_event_http(bootstrap) as url:
            _forbid_request_side_effects(request_only, projection)
            status, page = _event_http(url)
            assert status == 200 and page["account_id"] == app.spec.account_id
            assert page["events"] == [] and page["generation"] is None and page["through_event_id"] == 0
            assert page["projection"]["status"] == "CACHE_ONLY"
            assert page["projection"]["source_progress"] == "UNKNOWN"
            status, page = _event_http(url, "?through=1&generation=nonexistent-cut")
            assert status == 400 and page["code"] == "EVENT_CURSOR_INVALID"
            status, page = _event_http(url, "?from_day=2026-02-30")
            assert status == 400 and page["code"] == "EVENT_FILTER_INVALID"

        assert _risk_cache_cut(projection.stream) == before
        assert app._runtime._ledger.snapshot() == ledger_before
        assert app._scheduler.status()["plan_state"] == "PAUSED"


def test_actual_bootstrap_http_only_reads_cache_during_running_research(tmp_path, monkeypatch):
    with started(tmp_path, block_snapshot=True) as (bootstrap, _bench, clock, entered, finish):
        app = bootstrap.paper_application
        halt_test_pump(app)
        hub = app._risk_components
        projection = hub["event_projection"]
        clock.value = "2026-09-15T10:00:01+08:00"
        assert app._queue_research_worker_wake()
        assert entered.wait(3)
        try:
            with mounted_event_http(bootstrap) as url:
                before = _risk_cache_cut(projection.stream)
                ledger_before = app._runtime._ledger.snapshot()
                with monkeypatch.context() as request_only:
                    _forbid_request_side_effects(request_only, projection)
                    status, cold = _event_http(url)
                    assert status == 200 and cold["projection"]["status"] == "CACHE_ONLY"
                    assert not any(e["type"] == "SCHEDULE_TASK_STARTED" for e in cold["events"])
                    assert _risk_cache_cut(projection.stream) == before

                # Only the same original application's explicit owner hook
                # projects new source facts into the cache.
                app._catch_up_event_projection(hub)
                updated = _risk_cache_cut(projection.stream)
                assert updated != before
                status, page = _event_http(url)
                assert status == 200
                task = next(e for e in page["events"] if e["type"] == "SCHEDULE_TASK_STARTED")
                assert task["task_key"] == app._scheduler.status()["last_task_key"]
                assert task["time_basis"] == "TRUSTED_OBSERVATION" and task["digest"]
                assert page["projection"]["code"] is None
                assert page["projection"]["source_progress"] == "LAST_COMPLETED_PASS"
                assert _risk_cache_cut(projection.stream) == updated
                assert app._runtime._ledger.snapshot() == ledger_before

                with closing(sqlite3.connect(app._scheduler.path)) as db:
                    cursor = db.execute("SELECT seq,digest FROM events WHERE kind='TASK_STARTED'")
                    seq, digest = cursor.fetchone()
                    db.execute("UPDATE events SET digest='broken' WHERE seq=?", (seq,))
                    db.commit()
                try:
                    # Cached hash-verified rows do not prove that the original
                    # source has been rechecked at the time of a GET.
                    status, cached = _event_http(url)
                    assert status == 200 and cached["events"] == page["events"]
                    assert cached["projection"]["source_progress"] == "LAST_COMPLETED_PASS"
                    assert _risk_cache_cut(projection.stream) == updated
                    app._catch_up_event_projection(hub)
                    after_observation = _risk_cache_cut(projection.stream)
                    status, blocked = _event_http(url)
                    assert status == 503 and blocked["projection"]["code"] is not None
                    assert "events" not in blocked
                    assert _risk_cache_cut(projection.stream) == after_observation
                finally:
                    with closing(sqlite3.connect(app._scheduler.path)) as db:
                        db.execute("UPDATE events SET digest=? WHERE seq=?", (digest, seq))
                        db.commit()
        finally:
            finish.set()


def test_actual_bootstrap_cached_page_is_not_relabelled_after_mounted_account_changes(tmp_path, monkeypatch):
    with started(tmp_path) as (bootstrap, _bench, _clock, _entered, _finish):
        app = bootstrap.paper_application
        halt_test_pump(app)
        hub = app._risk_components
        projection = hub["event_projection"]
        projection.stream.append_event(
            "CONTROLLED_CACHE_OWNER_CHANGE", 1, "ERROR_RECOVERABLE",
            trading_day=None, account_id=app.spec.account_id,
            payload={"component": "CACHE_OWNER_TEST", "recoverable_code": "CONTROLLED_RECORD"},
        )
        assert projection.stream.query()["events"]
        before = _risk_cache_cut(projection.stream)
        ledger_before = app._runtime._ledger.snapshot()
        native_query = projection.stream.query
        read_started, allow_reply = Event(), Event()
        responses = []

        def held_query(**options):
            page = native_query(**options)
            read_started.set()
            assert allow_reply.wait(3)
            return page

        with monkeypatch.context() as controlled, mounted_event_http(bootstrap) as url:
            controlled.setattr(projection.stream, "query", held_query)
            reader = Thread(target=lambda: responses.append(_event_http(url)))
            reader.start()
            try:
                assert read_started.wait(2)
                # Only the mounted identity projection changes here, not the
                # fixture's SQLite owners or cached records.
                controlled.setattr(app, "_spec", replace(app._spec, account_id="other-test-account"))
            finally:
                allow_reply.set()
                reader.join(3)
            assert not reader.is_alive()
            assert responses == [(409, {"error": "EVENT_OWNER_SCOPE_CHANGED", "code": "EVENT_OWNER_SCOPE_CHANGED"})]

        assert _risk_cache_cut(projection.stream) == before
        assert app._runtime._ledger.snapshot() == ledger_before


def test_durability_observation_links_original_block_and_backfills_legacy_cache(tmp_path, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (
            p, ledger, _clock, scheduler, policies, locks, team, graph):
        def lose_receipt(stage):
            if stage == "after_commit":
                raise RuntimeError("LOST_RECEIPT")

        ledger.fault = lose_receipt
        with pytest.raises(RuntimeError, match="LOST_RECEIPT"):
            accept(ledger, "durability-link")
        ledger.fault = lambda *_args: None

        drain_projection(p, limit=2)
        pending_event = next(
            event for event in p.stream.query(filters={"event_type": "ERROR_RECOVERABLE"})["events"]
            if event["payload"].get("recoverable_code") == "PENDING_DURABILITY_CHECK"
        )
        assert not [event for event in p.stream.query(filters={"event_type": "LEDGER_TRANSACTION_COMMITTED"})["events"]
                    if event["payload"].get("durability_status") == "VERIFIED"]

        resolved_receipt = ledger.recover_pending_durability()
        assert resolved_receipt["timing_status"] == "VERIFIED"
        page = ledger.event_facts(limit=100)
        facts = page["rows"]
        origin = next(fact for fact in facts
                      if fact["body"].get("action") == "ACCEPT"
                      and fact["body"].get("details", {}).get("command", {}).get("key") == "durability-link")
        observation = next(fact for fact in facts
                           if fact["body"].get("action") == "DURABILITY_OBSERVATION"
                           and fact["body"].get("details", {}).get("command", {}).get("key") == "durability-link")
        assert observation["command_origin"] == {"seq": origin["seq"], "digest": origin["digest"]}
        assert page["account_id"] == p.account_id

        # Simulate a pre-upgrade cache that already projected seq N and moved
        # its old cursor through that observation. Its event rows stay intact.
        for ordinal, event in enumerate(p._ledger(observation, page)):
            kind = event.pop("type")
            p.stream.append_event(
                "ledger.audit/v1/" + kind + "/" + str(ordinal), observation["seq"], kind,
                account_id=p.account_id, digest=observation["digest"], **event,
            )
        old_cursor = p.stream.projection_cursor("ledger.audit/v1")
        assert origin["seq"] <= old_cursor["seq"] < observation["seq"]
        p.stream.advance_projection(
            "ledger.audit/v1", old_cursor,
            {"seq": observation["seq"], "digest": observation["digest"]},
        )
        old_commit = next(
            event for event in p.stream.query(filters={"event_type": "LEDGER_TRANSACTION_COMMITTED"})["events"]
            if event["source"].startswith("ledger.audit/v1/")
        )

        # A fresh projector sees the old persisted cursor and backfills only
        # the new lifecycle source namespace, including after bounded pages.
        reopened = reopened_projection(
            p, ledger=ledger, scheduler=scheduler, policies=policies,
            locks=locks, team=team, graph=graph,
        )
        drain_projection(reopened, limit=2)
        linked = [event for event in reopened.stream.query(
            filters={"event_type": "LEDGER_TRANSACTION_COMMITTED"}
        )["events"] if event["payload"].get("durability_status") == "VERIFIED"]
        assert len(linked) == 1
        resolved = linked[0]
        assert resolved["payload"] == {
            "ledger_transaction_id": str(origin["seq"]),
            "command_key": "durability-link",
            "durability_status": "VERIFIED",
            "receipt_state": "ACCEPTED",
            "durability_observation_seq": observation["seq"],
        }
        assert resolved["source_seq"] == observation["seq"]
        assert resolved["digest"] == observation["digest"]
        assert resolved["references"]["ledger_transaction_id"] == str(origin["seq"])
        assert resolved["references"]["command_origin_digest"] == origin["digest"]
        assert resolved["references"]["correlation_id"] == "durability-link"
        assert resolved["account_id"] == p.account_id
        assert pending_event["severity"] == "BLOCK"
        persisted_errors = reopened.stream.query(filters={"event_type": "ERROR_RECOVERABLE"})["events"]
        assert next(event for event in persisted_errors if event["event_id"] == pending_event["event_id"]) == pending_event
        persisted_commits = reopened.stream.query(
            filters={"event_type": "LEDGER_TRANSACTION_COMMITTED"}
        )["events"]
        assert next(event for event in persisted_commits if event["event_id"] == old_commit["event_id"]) == old_commit
        assert "durability_status" not in old_commit["payload"]

        reopened_again = reopened_projection(
            reopened, ledger=ledger, scheduler=scheduler, policies=policies,
            locks=locks, team=team, graph=graph,
        )
        drain_projection(reopened_again, limit=2)
        linked_again = [event for event in reopened_again.stream.query(
            filters={"event_type": "LEDGER_TRANSACTION_COMMITTED"}
        )["events"] if event["payload"].get("durability_status") == "VERIFIED"]
        assert len(linked_again) == 1 and linked_again[0]["event_id"] == resolved["event_id"]


def test_verified_durability_with_missing_origin_stays_blocked(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (p, ledger, *_):
        def lose_receipt(stage):
            if stage == "after_commit":
                raise RuntimeError("LOST_RECEIPT")

        ledger.fault = lose_receipt
        with pytest.raises(RuntimeError, match="LOST_RECEIPT"):
            accept(ledger, "origin-missing")
        ledger.fault = lambda *_args: None
        ledger.recover_pending_durability()
        original_read = ledger.event_facts

        def missing_origin(*args, **kwargs):
            page = original_read(*args, **kwargs)
            for fact in page["rows"]:
                if fact.get("body", {}).get("action") == "DURABILITY_OBSERVATION":
                    fact["command_origin"] = None
            return page

        monkeypatch.setattr(ledger, "event_facts", missing_origin)
        p._sources = tuple(
            (source, missing_origin if source.startswith("ledger.") else read, project)
            for source, read, project in p._sources
        )
        drain_projection(p, limit=2)
        errors = p.stream.query(filters={"event_type": "ERROR_RECOVERABLE"})["events"]
        assert any(event["payload"].get("recoverable_code") == "COMMAND_ORIGIN_UNVERIFIED"
                   and event["severity"] == "BLOCK"
                   and event["references"].get("correlation_id") == "origin-missing" for event in errors)
        assert not [event for event in p.stream.query(
            filters={"event_type": "LEDGER_TRANSACTION_COMMITTED"}
        )["events"] if event["payload"].get("durability_status") == "VERIFIED"]


def test_partial_fill_projection_replays_old_append_ahead_of_cursor_without_rewriting(tmp_path, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
                              partial=True) as (p, ledger, clock, scheduler, policies, locks, team, graph):
        policy = PartialControlledPolicy()
        order_terms = partial_terms(quantity=200)
        accepted = partial_accept(ledger, "partial-cache-order", order_terms)
        clock.set(PARTIAL_DAY_1, "09:32:30")
        first = partial_confirm(
            ledger, "partial-cache-fill-1", accepted["order_id"],
            partial_event_for(order_terms, policy, volume=1000, end="09:32:00", hash_token="partial-cache-1"),
        )
        clock.set(PARTIAL_DAY_1, "09:33:30")
        second = partial_confirm(
            ledger, "partial-cache-fill-2", accepted["order_id"],
            partial_event_for(order_terms, policy, volume=1000, end="09:33:00", hash_token="partial-cache-2"),
        )
        assert first["state"] == "PARTIALLY_FILLED" and second["state"] == "FILLED"
        assert first["result"]["fill_quantity"] == second["result"]["fill_quantity"] == 100
        page = ledger.event_facts(limit=100)
        second_fact = next(fact for fact in page["rows"]
                           if fact["body"].get("action") == "DURABILITY_OBSERVATION"
                           and fact["body"].get("details", {}).get("command", {}).get("key") == "partial-cache-fill-2")
        prior_fact = next(fact for fact in page["rows"] if fact["seq"] == second_fact["seq"] - 1)
        legacy_fill = None
        legacy_ordinal = None
        for ordinal, event in enumerate(p._ledger(second_fact, page)):
            if event.get("type") == "FILL_RECORDED":
                legacy_fill, legacy_ordinal = event, ordinal
                break
        assert legacy_fill is not None and legacy_fill["payload"]["quantity"] == order_terms.quantity
        legacy_fill.pop("type")
        seeded = p.stream.append_event(
            "ledger.audit/v1/FILL_RECORDED/" + str(legacy_ordinal), second_fact["seq"], "FILL_RECORDED",
            account_id=p.account_id, digest=second_fact["digest"], **legacy_fill,
        )
        p.stream.advance_projection(
            "ledger.audit/v1", p.stream.projection_cursor("ledger.audit/v1"),
            {"seq": prior_fact["seq"], "digest": prior_fact["digest"]},
        )

        reopened = reopened_projection(
            p, ledger=ledger, scheduler=scheduler, policies=policies,
            locks=locks, team=team, graph=graph,
        )
        drain_projection(reopened, limit=2)
        all_fills = reopened.stream.query(filters={"event_type": "FILL_RECORDED"})["events"]
        legacy = [event for event in all_fills if "filled_quantity" not in event["payload"]]
        enriched = [event for event in all_fills if "filled_quantity" in event["payload"]]
        assert len(legacy) == 1 and legacy[0]["event_id"] == seeded["event_id"]
        assert legacy[0]["payload"]["quantity"] == order_terms.quantity
        assert len(enriched) == 2
        by_key = {event["payload"]["fill_key"]: event for event in enriched}
        for key, receipt in (("partial-cache-fill-1", first), ("partial-cache-fill-2", second)):
            event = by_key[key]
            payload = event["payload"]
            assert payload["quantity"] == receipt["result"]["fill_quantity"] == 100
            assert payload["fee"] == receipt["result"]["fees"]
            assert payload["filled_quantity"] == receipt["result"]["filled_quantity"]
            assert payload["remaining_quantity"] == receipt["result"]["remaining_quantity"]
            assert payload["cumulative_gross"] == receipt["result"]["cumulative_gross"]
            assert payload["cumulative_fees"] == receipt["result"]["cumulative_fees"]
            assert payload["fee_lines"] == receipt["result"]["fee_lines"]
            assert event["references"]["correlation_id"] == key
            assert event["references"]["order_id"] == accepted["order_id"]
        assert by_key["partial-cache-fill-1"]["payload"]["remaining_quantity"] == 100
        assert by_key["partial-cache-fill-2"]["payload"]["remaining_quantity"] == 0

        reopened_again = reopened_projection(
            reopened, ledger=ledger, scheduler=scheduler, policies=policies,
            locks=locks, team=team, graph=graph,
        )
        drain_projection(reopened_again, limit=2)
        again = reopened_again.stream.query(filters={"event_type": "FILL_RECORDED"})["events"]
        assert [event["event_id"] for event in again] == [event["event_id"] for event in all_fills]


@pytest.mark.parametrize("terminal_action", ["cancel", "replace"])
def test_partial_terminal_projection_binds_remainder_to_unique_terminal_command_after_later_orders(
        tmp_path, terminal_action, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
                              partial=True) as (p, ledger, clock, scheduler, policies, locks, team, graph):
        policy = PartialControlledPolicy()
        order_terms = partial_terms(quantity=200)
        accepted = partial_accept(ledger, "partial-terminal-order", order_terms)
        clock.set(PARTIAL_DAY_1, "09:32:30")
        fill = partial_confirm(
            ledger, "partial-terminal-fill", accepted["order_id"],
            partial_event_for(order_terms, policy, volume=1000, end="09:32:00", hash_token="terminal-fill"),
        )
        assert fill["state"] == "PARTIALLY_FILLED"
        terminal_key = "partial-terminal-" + terminal_action
        terminal_version = ledger.snapshot()["version"]
        if terminal_action == "cancel":
            terminal_receipt = ledger.cancel(terminal_key, terminal_version, accepted["order_id"])
            retry = ledger.cancel(terminal_key, terminal_version, accepted["order_id"])
            event_kind = "ORDER_CANCELED"
        else:
            replacement_terms = partial_terms(quantity=100)
            terminal_receipt = ledger.replace(
                terminal_key, terminal_version, accepted["order_id"], replacement_terms,
            )
            retry = ledger.replace(
                terminal_key, terminal_version, accepted["order_id"], replacement_terms,
            )
            event_kind = "ORDER_REPLACED"
        assert retry == terminal_receipt
        head_after_terminal = ledger.event_facts(limit=1)["head_seq"]
        assert ledger.event_facts(limit=1)["head_seq"] == head_after_terminal

        # Advance the Ledger head with an unrelated order. The old order is
        # immutable terminal context and must remain tied to its own command.
        later = partial_accept(
            ledger, "partial-terminal-following-order",
            partial_terms(instrument_id="600001.SH", quantity=100),
        )
        assert later["state"] == "ACCEPTED"
        page = ledger.event_facts(limit=100)
        terminal_origin_fact = next(fact for fact in page["rows"]
                                    if fact["body"].get("action") == terminal_action.upper()
                                    and fact["body"].get("details", {}).get("command", {}).get("key") == terminal_key)
        terminal_fact = next(fact for fact in page["rows"]
                             if fact["body"].get("action") == "DURABILITY_OBSERVATION"
                             and fact["body"].get("details", {}).get("command", {}).get("key") == terminal_key)
        terminal_dto = page["terminal_order_facts"][terminal_fact["seq"]]
        assert terminal_dto["account_id"] == p.account_id
        assert terminal_dto["terminal_command"]["seq"] == terminal_origin_fact["seq"]
        assert terminal_dto["terminal_command"]["digest"] == terminal_origin_fact["digest"]
        assert terminal_dto["terminal_command"]["key"] == terminal_key
        assert terminal_dto["order"]["order_id"] == accepted["order_id"]
        assert terminal_dto["order"]["fill_progress"]["filled_quantity"] == 100
        assert terminal_dto["order"]["fill_progress"]["remaining_quantity"] == 0
        assert terminal_dto["order"]["fill_progress"]["cancelled_quantity"] == 100
        assert terminal_dto["as_of"]["head_seq"] == page["head_seq"] > terminal_fact["seq"]
        assert terminal_dto["as_of"]["head_digest"] == page["head_digest"]

        drain_projection(p, limit=2)
        enriched = [event for event in p.stream.query(filters={"event_type": event_kind})["events"]
                    if event["payload"].get("reservation_key") == terminal_key
                    and event["payload"].get("terminal_order_state")]
        assert len(enriched) == 1
        event = enriched[0]
        payload = event["payload"]
        assert payload["terminal_order_state"] == ("CANCELLED" if terminal_action == "cancel" else "REPLACED")
        assert terminal_dto["as_of"]["head_seq"] == page["head_seq"]
        assert terminal_dto["as_of"]["head_digest"] == page["head_digest"]
        assert payload["terminal_as_of_seq"] == terminal_fact["seq"]
        assert payload["terminal_as_of_digest"] == terminal_fact["digest"]
        if terminal_action == "cancel":
            assert payload["filled_quantity"] == 100
            assert payload["remaining_quantity"] == 0
            assert payload["cancelled_quantity"] == 100
            assert payload["cumulative_fees"] == fill["fill_progress"]["cumulative_fees"]
        else:
            assert payload["replaced_order_key"] == accepted["order_id"]
            assert payload["replaced_order_filled_quantity"] == 100
            assert payload["replaced_order_remaining_quantity"] == 0
            assert payload["replaced_order_cancelled_quantity"] == 100
            assert payload["replaced_order_cumulative_fees"] == fill["fill_progress"]["cumulative_fees"]
        assert event["references"]["ledger_transaction_id"] == str(terminal_origin_fact["seq"])
        assert event["references"]["command_origin_digest"] == terminal_origin_fact["digest"]
        assert event["references"]["correlation_id"] == terminal_key

        reopened = reopened_projection(
            p, ledger=ledger, scheduler=scheduler, policies=policies,
            locks=locks, team=team, graph=graph,
        )
        drain_projection(reopened, limit=2)
        after_restart = [item for item in reopened.stream.query(filters={"event_type": event_kind})["events"]
                         if item["payload"].get("reservation_key") == terminal_key
                         and item["payload"].get("terminal_order_state")]
        assert len(after_restart) == 1 and after_restart[0]["event_id"] == event["event_id"]


@pytest.mark.parametrize("terminal_action", ["cancel", "replace"])
def test_terminal_projection_restarts_after_append_cursor_failure_and_later_ledger_commit(
        tmp_path, terminal_action, monkeypatch, *, isolated_profile_lease_factory):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
                              partial=True) as (p, ledger, clock, scheduler, policies, locks, team, graph):
        policy = PartialControlledPolicy()
        order_terms = partial_terms(quantity=200)
        accepted = partial_accept(ledger, "cursor-failure-order", order_terms)
        clock.set(PARTIAL_DAY_1, "09:32:30")
        fill = partial_confirm(
            ledger, "cursor-failure-fill", accepted["order_id"],
            partial_event_for(order_terms, policy, volume=1000, end="09:32:00", hash_token="cursor-failure-fill"),
        )
        assert fill["state"] == "PARTIALLY_FILLED"

        terminal_key = "cursor-failure-" + terminal_action
        terminal_version = ledger.snapshot()["version"]
        if terminal_action == "cancel":
            terminal_receipt = ledger.cancel(terminal_key, terminal_version, accepted["order_id"])
            event_kind = "ORDER_CANCELED"
            replacement_terms = None
        else:
            replacement_terms = partial_terms(quantity=100)
            terminal_receipt = ledger.replace(
                terminal_key, terminal_version, accepted["order_id"], replacement_terms,
            )
            event_kind = "ORDER_REPLACED"
        assert terminal_receipt["timing_status"] == "VERIFIED"

        terminal_page = ledger.event_facts(limit=100)
        terminal_fact = next(fact for fact in terminal_page["rows"]
                             if fact["body"].get("action") == "DURABILITY_OBSERVATION"
                             and fact["body"].get("details", {}).get("command", {}).get("key") == terminal_key)
        assert terminal_page["terminal_order_facts"][terminal_fact["seq"]]["as_of"] == {
            "head_seq": terminal_page["head_seq"], "head_digest": terminal_page["head_digest"],
        }

        source = "ledger.lifecycle/v1"
        before_cursor = p.stream.projection_cursor(source)
        assert before_cursor == {"seq": 0, "digest": None}
        real_advance = p.stream.advance_projection

        def fail_after_lifecycle_append(selected_source, expected, cursor):
            if selected_source == source:
                raise RuntimeError("INJECTED_CURSOR_FAILURE_AFTER_EVENT_APPEND")
            return real_advance(selected_source, expected, cursor)

        monkeypatch.setattr(p.stream, "advance_projection", fail_after_lifecycle_append)
        first_state = p.catch_up(limit=100)
        lifecycle_state = next(item for item in first_state["sources"] if item["source"] == source)
        assert lifecycle_state["code"] == "EVENT_PROJECTION_UNAVAILABLE"
        assert p.stream.projection_cursor(source) == before_cursor
        original = [event for event in p.stream.query(filters={"event_type": event_kind})["events"]
                    if event["source"].startswith(source + "/")
                    and event["payload"].get("terminal_order_state")]
        assert len(original) == 1
        original_event = original[0]
        assert original_event["payload"]["terminal_as_of_seq"] == terminal_fact["seq"]
        assert original_event["payload"]["terminal_as_of_digest"] == terminal_fact["digest"]

        # A later valid commit changes the page head while the lifecycle cursor
        # remains behind the already-appended terminal event.
        later = partial_accept(
            ledger, "cursor-failure-later-order",
            partial_terms(instrument_id="600001.SH", quantity=100),
        )
        assert later["state"] == "ACCEPTED"
        later_page = ledger.event_facts(limit=100)
        assert later_page["head_seq"] > terminal_page["head_seq"]
        assert later_page["head_digest"] != terminal_page["head_digest"]

        monkeypatch.setattr(p.stream, "advance_projection", real_advance)
        restarted = reopened_projection(
            p, ledger=ledger, scheduler=scheduler, policies=policies,
            locks=locks, team=team, graph=graph,
        )
        restart_state = restarted.catch_up(limit=100)
        restarted_lifecycle = next(item for item in restart_state["sources"] if item["source"] == source)
        assert restarted_lifecycle["code"] is None
        assert restarted.stream.projection_cursor(source) == {
            "seq": later_page["head_seq"], "digest": later_page["head_digest"],
        }
        replayed = [event for event in restarted.stream.query(filters={"event_type": event_kind})["events"]
                    if event["source"].startswith(source + "/")
                    and event["payload"].get("terminal_order_state")]
        assert len(replayed) == 1
        assert replayed[0]["event_id"] == original_event["event_id"]
        assert replayed[0]["payload"]["terminal_as_of_seq"] == terminal_fact["seq"]
        assert replayed[0]["payload"]["terminal_as_of_digest"] == terminal_fact["digest"]
        assert replayed[0]["payload"]["terminal_as_of_seq"] != later_page["head_seq"]

        if terminal_action == "cancel":
            assert ledger.cancel(terminal_key, terminal_version, accepted["order_id"]) == terminal_receipt
        else:
            assert ledger.replace(
                terminal_key, terminal_version, accepted["order_id"], replacement_terms,
            ) == terminal_receipt

def test_abandoned_ledger_command_stops_projecting_a_durability_block():
    """A rolled-back commit must not keep an operator-facing recovery block."""
    projection = object.__new__(PaperEventProjection)
    projection.account_id = "isolated-paper"

    def fact(*, abandoned):
        command = dict(
            key="buy",
            body=json.dumps(dict(payload=dict(action="ACCEPT", terms=dict(target_date="2026-09-15")),
                                expected_version=0)),
            result=json.dumps(dict(state="TIMING_UNCERTAIN", timing_status="UNVERIFIED",
                               must_commit_before="2026-09-15T09:15:00+08:00", order_id="O-1")),
        )
        row = dict(seq=1, digest="0" * 64,
                   body=dict(action="ACCEPT", details=dict(payload={}, command=command)))
        if abandoned:
            row["command_abandoned"] = True
        return row

    live = list(projection._ledger(fact(abandoned=False), {}))
    assert [event["type"] for event in live] == ["ERROR_RECOVERABLE"]
    assert live[0]["payload"]["recoverable_code"] == "UNVERIFIED"
    assert live[0]["severity"] == "BLOCK"

    # The same historical receipt, abandoned explicitly, projects nothing:
    # its economic effect was rolled back and no order survived it.
    assert list(projection._ledger(fact(abandoned=True), {})) == []
