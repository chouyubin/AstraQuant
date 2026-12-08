"""Same-cut admission reads on the original Ledger in a disposable scope fixture."""
from contextlib import closing
from dataclasses import replace
import hashlib
import json
import os
import sqlite3

import pytest

import aq_next.daily_scope_order as selector
from aq_next.persistence import event_facts, ledger as ledger_module
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from test_daily_scope_order import (
    ROOT_DECISION, ROOT_TARGET, _resolve, _terms, scope_order_env as _native_scope_order_env,
)


def _fixture_secret_protector():
    envelopes = {}

    def protect(raw, *, decrypt):
        if decrypt:
            return envelopes[raw]
        value = json.loads(raw)
        assert (
            value.get("schema") == "AQN-CONNECTION/1"
            and value.get("api_key") == "controlled-test-only-secret"
            or value.get("schema") == "AQN-DATA-CONNECTIONS/1"
            and set(value["connections"]) == {"EFINANCE"}
            and not value["connections"]["EFINANCE"]["credentials"]
        ), "no non-fixture secret can use this in-process adapter"
        token = b"CONTROLLED-ORDER-LEDGER-CUT:" + hashlib.sha256(raw).digest()
        envelopes[token] = raw
        return token

    return protect


@pytest.fixture
def scope_order_env(tmp_path, monkeypatch):
    if os.name != "nt":
        from aq_next.providers import secret_store

        # Only the platform protector for the existing fixture's fake saved
        # metadata is replaced. All account and Ledger validators stay original.
        monkeypatch.setattr(secret_store, "_crypt", _fixture_secret_protector())
    yield from _native_scope_order_env.__wrapped__(tmp_path)


def _order_terms(env):
    return _terms(
        env.spec.policy, calendar_id=env.spec.calendar_id,
        trading_days=env.spec.calendar_days, decision=ROOT_DECISION, target=ROOT_TARGET,
    )


def _accept(env, key):
    return env.ledger.accept(key, env.ledger.snapshot()["version"], _order_terms(env))


def _later_audit_page(ledger):
    version = ledger.snapshot()["version"]
    for index in range(200 - ledger.event_facts()["head_seq"] + 1):
        version = ledger.control(f"controlled-page-history-{index:03}", version, "resume")["version"]
    assert ledger.event_facts()["head_seq"] == 201


@pytest.mark.parametrize("pages", [1, 2])
def test_committed_order_selector_uses_one_cut_with_ordinary_outer_checks(scope_order_env, monkeypatch, pages):
    env = scope_order_env
    key = "controlled-cut-accept"
    receipt = _accept(env, key)
    if pages == 2:
        _later_audit_page(env.ledger)
        # Put the selected REPLACE origin on the second page rather than
        # relying on the first-page ACCEPT of the old order.
        key = "controlled-cut-replace"
        receipt = env.ledger.replace(
            key, env.ledger.snapshot()["version"], receipt["order_id"],
            replace(_order_terms(env), limit_price="9.80"),
        )
    order_id = receipt["order_id"]
    before = env.ledger.snapshot()
    scheduler = env.scheduler._read_verified
    head = scheduler()["head"]
    audit = env.ledger.event_facts(command_key=key)["rows"][0]["body"]
    assert audit["action"] == ("ACCEPT" if pages == 1 else "REPLACE")
    assert json.loads(audit["details"]["command"]["result"])["timing_status"] == "PENDING_DURABILITY_CHECK"
    exact = env.ledger.command_receipt(key)
    assert exact["status"] == "COMMITTED"
    assert exact["result"] == receipt
    assert receipt["timing_status"] == "VERIFIED"
    assert receipt["durable_at_upper"] == before["orders"][order_id]["accepted_at"]

    native_reads = []
    checked_heads = []
    original_load = PaperLedgerStore._load.__func__

    def in_original_read(cls, db, **options):
        assert db.in_transaction
        assert db.execute("PRAGMA query_only").fetchone() == (1,)
        statements = []
        native_reads.append((db, statements, bool(env.lease._sqlite_connection_scopes)))
        db.set_trace_callback(statements.append)
        return original_load(cls, db, **options)

    def read_scheduler():
        # The real SQLite connection scope uses the Lease's common store
        # lock. Never nest Scheduler acquisition in that lock/order window.
        assert not env.lease._sqlite_connection_scopes
        result = scheduler()
        checked_heads.append(result["head"])
        return result

    with monkeypatch.context() as tap:
        tap.setattr(PaperLedgerStore, "_load", classmethod(in_original_read))
        tap.setattr(env.scheduler, "_read_verified", read_scheduler)
        context = _resolve(env, order_id)

    assert context.order_id == order_id and context.execution_policy is env.spec.policy
    # The independent original saved-account read is separate from the five
    # Ledger-owned reads (before, two in lineage, the local cut, final).
    assert len(native_reads) == 6, f"full verified Ledger loads: {len(native_reads)}"
    assert [scoped for _, _, scoped in native_reads] == [False, True, True, True, True, True]
    assert len({id(db) for db, _, _ in native_reads}) == 6
    _, cut_sql, _ = native_reads[4]
    assert sum(sql.startswith("SELECT COALESCE(MAX(seq),0),COUNT(*)") for sql in cut_sql) == pages
    assert sum(sql.startswith("SELECT body,result FROM commands WHERE key=") for sql in cut_sql) == 1
    assert not any(sql.startswith("SELECT COALESCE(MAX(seq),0),COUNT(*)")
                   for i, (_, statements, _) in enumerate(native_reads) if i != 4 for sql in statements)
    for db, _, _ in native_reads:
        with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
            db.execute("SELECT 1")
    assert checked_heads == [head] * 4
    assert env.ledger.snapshot() == before
    assert env.ledger.command_receipt(key) == exact
    if pages == 2:
        with monkeypatch.context() as tap:
            tap.setattr(ledger_module, "_DAILY_SCOPE_ORDER_MAX_EVENT_PAGES", 1)
            with pytest.raises(selector.DailyScopeOrderContextError) as refusal:
                _resolve(env, order_id)
        assert refusal.value.code == "DAILY_SCOPE_ORDER_AUDIT_LIMIT_EXCEEDED"


def _interrupted_accept(env, key):
    def interrupted(event):
        if event == "after_commit":
            raise RuntimeError("controlled lost durability observation")

    old_fault = env.ledger.fault
    env.ledger.fault = interrupted
    try:
        with pytest.raises(RuntimeError, match="controlled lost durability observation"):
            _accept(env, key)
    finally:
        env.ledger.fault = old_fault
    receipt = env.ledger.command_receipt(key)
    assert receipt["status"] == "PENDING"
    return receipt


@pytest.mark.parametrize("finish", ["verify", "abandon"])
def test_no_implicit_durability_or_abandoned_admission(scope_order_env, finish):
    env = scope_order_env
    key = "controlled-cut-interrupted"
    receipt = _interrupted_accept(env, key)
    order_id = receipt["result"]["order_id"]
    before = env.ledger.snapshot()
    assert order_id not in before["orders"]
    assert order_id in before["pending_changes"]["orders"]
    cut = env.ledger._daily_scope_order_read_cut(order_id)
    assert cut.book == before
    assert cut.admission_terms_json is None
    with pytest.raises(selector.DailyScopeOrderContextError) as refusal:
        _resolve(env, order_id)
    # The independent saved account identity excludes pending_commit before
    # the outer selector can reach its own Ledger read cut.
    assert refusal.value.code == "DAILY_SCOPE_ORDER_ROOT_INVALID"
    assert env.ledger.command_receipt(key) == receipt
    assert env.ledger.snapshot() == before

    if finish == "verify":
        assert env.ledger.recover_pending_durability()["timing_status"] == "VERIFIED"
        assert _resolve(env, order_id).order_id == order_id
    else:
        env.clock.value = receipt["result"]["must_commit_before"]
        with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
            env.ledger.recover_pending_durability()
        assert env.ledger.abandon_pending_durability(key, "CONTROLLED test")["timing_status"] == "ABANDONED"
        after = env.ledger.snapshot()
        with pytest.raises(selector.DailyScopeOrderContextError) as refusal:
            _resolve(env, order_id)
        assert refusal.value.code == "DAILY_SCOPE_ORDER_NOT_FOUND"
        assert env.ledger.command_receipt(key)["status"] == "ABANDONED"
        assert env.ledger.snapshot() == after


def test_final_book_fence_refuses_real_interleave_even_at_the_same_version(scope_order_env, monkeypatch):
    env = scope_order_env
    order_id = _accept(env, "controlled-cut-existing")["order_id"]
    verify_root = selector._validate_saved_root
    resolve_calendar = selector._resolve_calendar
    head = env.scheduler._read_verified()["head"]
    history = {}

    def leave_pending_after_verified_root(*args, **kwargs):
        verify_root(*args, **kwargs)
        # Root validation is original and succeeds before this concurrent
        # command; the Book before/read-cut then see the same pending version.
        history["pending"] = _interrupted_accept(env, "controlled-cut-other")
        history["before"] = env.ledger.snapshot()

    def recover_between_cut_and_final_read(*args, **kwargs):
        assert not env.lease._sqlite_connection_scopes
        result = resolve_calendar(*args, **kwargs)
        assert env.ledger.recover_pending_durability()["order_id"] == history["pending"]["result"]["order_id"]
        return result

    monkeypatch.setattr(selector, "_validate_saved_root", leave_pending_after_verified_root)
    monkeypatch.setattr(selector, "_resolve_calendar", recover_between_cut_and_final_read)
    with pytest.raises(selector.DailyScopeOrderContextError) as refusal:
        _resolve(env, order_id)
    assert refusal.value.code == "DAILY_SCOPE_ORDER_EVIDENCE_CHANGED"
    after = env.ledger.snapshot()
    assert after["version"] == history["before"]["version"] and after != history["before"]
    assert env.scheduler._read_verified()["head"] == head


@pytest.mark.parametrize(("tamper", "expected"), [
    ("state", "STATE_AUDIT_MISMATCH"),
    ("mirror", "COMMAND_AUDIT_MISMATCH"),
    ("missing_page_row", "DAILY_SCOPE_ORDER_AUDIT_UNAVAILABLE"),
    ("missing_origin", "DAILY_SCOPE_ORDER_RECEIPT_MISSING"),
    ("duplicate_on_later_page", "DAILY_SCOPE_ORDER_RECEIPT_AMBIGUOUS"),
    ("changed_origin_receipt", "DAILY_SCOPE_ORDER_RECEIPT_MISMATCH"),
])
def test_incomplete_or_conflicting_same_version_admission_refuses(scope_order_env, monkeypatch, tamper, expected):
    env = scope_order_env
    key = "controlled-cut-tamper-test"
    receipt = _accept(env, key)
    order_id = receipt["order_id"]
    if tamper == "duplicate_on_later_page":
        _later_audit_page(env.ledger)
    version = env.ledger.snapshot()["version"]
    head = env.scheduler._read_verified()["head"]

    # Explicitly corrupt only this disposable test DB. Re-link selected
    # histories so the later semantic checks, not just the hash check, run.
    with closing(sqlite3.connect(env.ledger.path)) as db, db:
        if tamper == "state":
            (raw_state,) = db.execute("SELECT body FROM state").fetchone()
            changed = json.loads(raw_state)
            changed["new_enabled"] = not changed["new_enabled"]
            db.execute("UPDATE state SET body=?", (canonical(changed),))
        elif tamper == "mirror":
            db.execute("UPDATE commands SET result=? WHERE key=?", (
                canonical(dict(receipt, controlled_tamper=True)), key,
            ))
        elif tamper == "missing_page_row":
            db.execute("UPDATE audit SET seq=seq+1 WHERE seq=(SELECT MAX(seq) FROM audit)")
        else:
            events = [(seq, json.loads(raw)) for seq, raw in db.execute("SELECT seq,body FROM audit ORDER BY seq")]
            origin = next(event for _, event in events if event["action"] == "ACCEPT")
            assert origin["details"]["command"]["key"] == key
            if tamper == "missing_origin":
                origin["action"] = "CONTROLLED_MISSING_ORIGIN"
            elif tamper == "duplicate_on_later_page":
                last_seq, last = events[-1]
                duplicate = dict(origin, state_hash=last["state_hash"], details=dict(
                    origin["details"], command=dict(origin["details"]["command"], result=canonical(receipt)),
                ))
                events.append((last_seq + 1, duplicate))
            else:
                command = origin["details"]["command"]
                command["result"] = canonical(dict(json.loads(command["result"]), controlled_tamper=True))
            prev = "0" * 64
            for seq, event in events:
                body = canonical(event)
                digest = hashlib.sha256((prev + body).encode()).hexdigest()
                db.execute("INSERT OR REPLACE INTO audit VALUES(?,?,?,?)", (seq, body, prev, digest))
                prev = digest

    if tamper not in {"state", "mirror"}:
        assert env.ledger.snapshot()["version"] == version
        assert env.ledger.command_receipt(key)["result"] == receipt
    else:
        with pytest.raises(LedgerError) as ledger_refusal:
            env.ledger._daily_scope_order_read_cut(order_id)
        assert ledger_refusal.value.code == expected
        # The top-level selector also retains the earlier independent saved
        # identity check, which refuses corrupt history as invalid Root.
        expected = "DAILY_SCOPE_ORDER_ROOT_INVALID"

    cursors = []
    if tamper == "duplicate_on_later_page":
        source_page = event_facts.source_page

        def observed_page(db, query, *, cursor=None, **kwargs):
            cursors.append(None if cursor is None else cursor["seq"])
            return source_page(db, query, cursor=cursor, **kwargs)

        monkeypatch.setattr(event_facts, "source_page", observed_page)
    with pytest.raises(selector.DailyScopeOrderContextError) as refusal:
        _resolve(env, order_id)
    assert refusal.value.code == expected
    if tamper == "missing_page_row":
        assert refusal.value.detail == "SOURCE_FACTS_INVALID"
    if tamper == "duplicate_on_later_page":
        assert cursors == [None, 200]
    with closing(sqlite3.connect(env.ledger.path)) as db:
        assert json.loads(db.execute("SELECT body FROM state").fetchone()[0])["version"] == version
    assert env.scheduler._read_verified()["head"] == head


@pytest.mark.parametrize(("method", "error", "code"), [
    ("_event_facts_from_verified_snapshot", OSError("CONTROLLED_PAGE_IO"), "DAILY_SCOPE_ORDER_AUDIT_UNAVAILABLE"),
    ("_command_receipt_from_verified_snapshot", LedgerError("IDEMPOTENCY_CONFLICT"), "DAILY_SCOPE_ORDER_RECEIPT_UNAVAILABLE"),
])
def test_page_and_exact_receipt_failures_keep_their_public_code(scope_order_env, monkeypatch, method, error, code):
    env = scope_order_env
    order_id = _accept(env, "controlled-cut-fault-stage")["order_id"]

    def one_failed_read(db, *args, **kwargs):
        assert db.in_transaction and env.lease._sqlite_connection_scopes
        raise error

    with monkeypatch.context() as tap:
        tap.setattr(env.ledger, method, one_failed_read)
        with pytest.raises(selector.DailyScopeOrderContextError) as refusal:
            _resolve(env, order_id)
    assert (refusal.value.code, refusal.value.detail) == (code, str(error))
    assert not env.lease._sqlite_connection_scopes
    assert _resolve(env, order_id).order_id == order_id
