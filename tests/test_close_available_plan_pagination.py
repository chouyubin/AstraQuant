"""CONTROLLED: bounded Session plan projection over original recorded events."""

import base64
import json
import re
import sqlite3
from types import SimpleNamespace

import pytest

import aq_next.paper_session as session_module
from aq_next.execution.close_available import build_plan
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_session import PaperSessionError, PaperSessionStore
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_close_available import CALENDAR, TARGET, _Clock, _policy


CONFIGURATION = "c" * 64


@pytest.fixture
def make_session(tmp_path):
    leases = []

    def build(name="source", account_id="plan-page-account"):
        profile = tmp_path / name
        profile.mkdir()
        lease = ProfileLease.acquire(profile)
        leases.append(lease)
        clock = _Clock()
        policy = _policy()
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=lease,
            policies={policy.policy_id: policy},
            calendars={"calendar@close/1": CALENDAR}, clock=clock,
        )
        ledger.initialize(account_id, "100000.00", origin="PAPER_DEFAULT")
        ledger.control("initial-resume", ledger.snapshot()["version"], "resume")
        coordinator = PaperCoordinator(
            ledger, profile / "paper-jobs.sqlite3", profile_lease=lease,
        )
        coordinator.initialize_storage()
        store = PaperSessionStore.create(
            profile, profile_lease=lease, ledger_state=ledger.snapshot(),
            strategy_version="PLAN-PAGE@1", configuration_digest=CONFIGURATION,
            jobs_path=coordinator.jobs_path,
        )
        store.bind_runtime_state(ledger.snapshot(), coordinator.jobs_path)
        return SimpleNamespace(
            profile=profile, lease=lease, ledger=ledger, coordinator=coordinator,
            store=store, policy=policy,
        )

    try:
        yield build
    finally:
        for lease in reversed(leases):
            lease.close()


def _record_plan(env, key):
    state = env.ledger.snapshot()
    plan = build_plan(
        command_key=key, state=state, target_date=TARGET, policy=env.policy,
        policy_id=env.policy.policy_id, calendar_id="calendar@close/1",
        price_resolver=lambda *_: "9.05",
    )
    env.store.record_close_available_plan(command_key=key, plan=plan, ledger_state=state)
    return plan


def _record_control(env, key):
    state = env.ledger.snapshot()
    # A new real RESUME command yields an unrelated Session handle while
    # keeping later CLOSE_AVAILABLE plans eligible under their original gate.
    action = "resume"
    receipt = env.ledger.control(key, state["version"], action)
    env.store.record_control(
        action=action.upper(), control_key=key, receipt=receipt,
        ledger_state=env.ledger.snapshot(),
    )


def _cold_store(env):
    # Deliberately do not call open(), whose whole-history verifier is separate
    # from this read-only bounded projection contract.
    return PaperSessionStore(
        env.profile, profile_lease=env.lease, configuration_digest=CONFIGURATION,
    )


def test_empty_session_and_public_page_argument_boundaries(make_session):
    store = _cold_store(make_session())
    page = store.list_close_available_plans(limit=50)
    assert page["through"] == {"sequence": 0, "digest": "GENESIS"}
    assert page["items"] == [] and page["next_cursor"] is None
    assert page["limit"] == 50 and page["scanned_count"] == 0
    assert page["scan_limit"] == 256
    for invalid_limit in (True, 0, 51, "20", None):
        with pytest.raises(PaperSessionError, match="^PAPER_SESSION_CLOSE_PAGE_LIMIT_INVALID$"):
            store.list_close_available_plans(limit=invalid_limit)
    for invalid_cursor in ("", "x" * 4097):
        with pytest.raises(PaperSessionError, match="^PAPER_SESSION_CLOSE_CURSOR_INVALID$"):
            store.list_close_available_plans(cursor=invalid_cursor)


def test_fixed_cut_pages_skip_other_handles_and_exclude_later_plans(make_session):
    env = make_session()
    _record_control(env, "before-old")
    oldest = _record_plan(env, "oldest")
    _record_control(env, "between-plans")
    newest = _record_plan(env, "newest")
    _record_control(env, "after-new")

    first = env.store.list_close_available_plans(limit=1)
    assert first["schema"] == "AQN-CLOSE-AVAILABLE-PLAN-PAGE/1"
    assert first["account_id"] == env.ledger.snapshot()["account_id"]
    assert first["through"]["sequence"] == 5
    assert first["limit"] == 1 and first["scan_limit"] == 256
    assert first["scanned_count"] == 2
    assert first["items"] == [{
        "sequence": 4, "command_key": "newest", "record_status": "VALID", "plan": newest,
    }]
    assert first["next_cursor"] is not None

    _record_plan(env, "inserted-after-cut")
    second = _cold_store(env).list_close_available_plans(cursor=first["next_cursor"], limit=1)
    assert second["through"] == first["through"]
    assert second["session_id"] == first["session_id"]
    assert second["scanned_count"] == 2
    assert second["items"] == [{
        "sequence": 2, "command_key": "oldest", "record_status": "VALID", "plan": oldest,
    }]
    last = _cold_store(env).list_close_available_plans(cursor=second["next_cursor"], limit=1)
    assert last["through"] == first["through"]
    assert last["items"] == [] and last["next_cursor"] is None
    assert last["scanned_count"] == 1
    fresh = env.store.list_close_available_plans(limit=1)
    assert fresh["through"]["sequence"] == 6
    assert fresh["items"][0]["command_key"] == "inserted-after-cut"


def test_scan_budget_can_return_empty_page_with_continuation(make_session, monkeypatch):
    env = make_session()
    plan = _record_plan(env, "below-controls")
    _record_control(env, "control-one")
    _record_control(env, "control-two")
    # Only lower the projection's scan budget; all stored events were issued
    # through the original Session and Ledger owners without patched gates.
    monkeypatch.setattr(session_module, "_CLOSE_PLAN_SCAN_LIMIT", 2)
    first = env.store.list_close_available_plans(limit=20)
    assert first["scan_limit"] == 2 and first["scanned_count"] == 2
    assert first["items"] == [] and first["next_cursor"] is not None
    second = _cold_store(env).list_close_available_plans(cursor=first["next_cursor"], limit=20)
    assert second["through"] == first["through"]
    assert second["scanned_count"] == 1 and second["next_cursor"] is None
    assert second["items"] == [{
        "sequence": 1, "command_key": "below-controls", "record_status": "VALID", "plan": plan,
    }]


@pytest.mark.parametrize("binding_change", ["account", "same-profile-session"])
def test_cursor_rejects_another_account_or_session(make_session, binding_change):
    source = make_session()
    _record_plan(source, "source-old")
    _record_plan(source, "source-new")
    cursor = source.store.list_close_available_plans(limit=1)["next_cursor"]
    if binding_change == "account":
        other = make_session("other", "other-account")
        _record_plan(other, "other-plan")
    else:
        source.store = PaperSessionStore.create(
            source.profile, profile_lease=source.lease,
            ledger_state=source.ledger.snapshot(), strategy_version="PLAN-PAGE@2",
            configuration_digest=CONFIGURATION, jobs_path=source.coordinator.jobs_path,
            rebind=True, archive_path=source.profile / "prior-session.sqlite3",
        )
        source.store.bind_runtime_state(source.ledger.snapshot(), source.coordinator.jobs_path)
        _record_plan(source, "rebound-plan")
        other = source
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_CLOSE_CURSOR_INVALID$"):
        _cold_store(other).list_close_available_plans(cursor=cursor, limit=1)


@pytest.mark.parametrize("field", ["before_sequence", "expected_digest", "account_id"])
def test_cursor_payload_tampering_cannot_skip_original_events(make_session, field):
    env = make_session()
    _record_plan(env, "cursor-old")
    _record_plan(env, "cursor-new")
    cursor = env.store.list_close_available_plans(limit=1)["next_cursor"]
    encoded, signature = cursor.split(".")
    payload = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    payload[field] = {
        "before_sequence": 1, "expected_digest": "f" * 64, "account_id": "forged-account",
    }[field]
    # Change only the signed payload; the caller has no authority to mint a
    # new cursor signature or to choose an unverified predecessor.
    changed = base64.urlsafe_b64encode(json.dumps(
        payload, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).decode("ascii").rstrip("=") + "." + signature
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_CLOSE_CURSOR_INVALID$"):
        _cold_store(env).list_close_available_plans(cursor=changed, limit=1)


def test_corrupt_handle_projection_is_explicit_without_returning_plan(make_session):
    env = make_session()
    _record_plan(env, "damaged-projection")
    with sqlite3.connect(env.store.path) as db:
        db.execute(
            "UPDATE handles SET body=? WHERE key=?",
            ("{}", "close-available-plan:damaged-projection"),
        )
    page = _cold_store(env).list_close_available_plans()
    assert page["scanned_count"] == 1 and page["next_cursor"] is None
    assert len(page["items"]) == 1
    item = page["items"][0]
    assert item["sequence"] == 1 and item["command_key"] == "damaged-projection"
    assert item["record_status"] == "CORRUPT"
    assert "plan" not in item and item["error_code"] == "PAPER_SESSION_CLOSE_PLAN_INVALID"


def test_original_long_and_control_character_plan_keys_remain_valid(make_session):
    env = make_session()
    # The original recorder accepts these nonempty keys; the directory must
    # retain these valid historical records without imposing a new key rule.
    keys = ("x" * 257, "control\x1fkey")
    plans = [_record_plan(env, key) for key in keys]
    page = _cold_store(env).list_close_available_plans()
    assert page["scanned_count"] == 2 and page["next_cursor"] is None
    assert page["items"] == [
        {
            "sequence": sequence, "command_key": keys[sequence - 1],
            "record_status": "VALID", "plan": plans[sequence - 1],
        }
        for sequence in (2, 1)
    ]
    assert all("error_code" not in item for item in page["items"])


@pytest.mark.parametrize("damage", ["metadata", "session_anchor", "jobs_anchor", "middle_event"])
def test_metadata_and_chain_anchor_corruption_fail_closed(make_session, damage):
    env = make_session()
    _record_plan(env, "first")
    _record_control(env, "middle")
    _record_plan(env, "last")
    if damage == "metadata":
        with sqlite3.connect(env.store.path) as db:
            body = json.loads(db.execute("SELECT body FROM metadata WHERE id=1").fetchone()[0])
            body["account_id"] = "tampered-account"
            db.execute("UPDATE metadata SET body=? WHERE id=1", (json.dumps(body),))
    elif damage in {"session_anchor", "jobs_anchor"}:
        column = "session_digest" if damage == "session_anchor" else "jobs_digest"
        with sqlite3.connect(env.coordinator.jobs_path) as db:
            db.execute(f"UPDATE paper_session_binding SET {column}=? WHERE id=1", ("f" * 64,))
    else:
        with sqlite3.connect(env.store.path) as db:
            db.execute("UPDATE handle_events SET body='{}' WHERE seq=2")
    expected = {
        "metadata": "PAPER_SESSION_METADATA_INVALID",
        "session_anchor": "PAPER_SESSION_JOBS_BINDING_MISMATCH",
        "jobs_anchor": "PAPER_SESSION_JOBS_BINDING_MISMATCH",
        "middle_event": "PAPER_SESSION_HANDLE_INTEGRITY_FAILURE",
    }[damage]
    with pytest.raises(PaperSessionError, match="^" + expected + "$"):
        _cold_store(env).list_close_available_plans(limit=20)


def test_sql_reads_are_bounded_without_full_session_verifier(make_session, monkeypatch):
    env = make_session()
    _record_plan(env, "sql-old")
    _record_control(env, "sql-middle")
    _record_plan(env, "sql-new")

    def forbidden_full_read(*_args, **_kwargs):
        raise AssertionError("paged projection called the full Session verifier")

    monkeypatch.setattr(PaperSessionStore, "_read_verified", forbidden_full_read)
    statements = []
    original_connect = sqlite3.connect

    def observe_connect(*args, **kwargs):
        db = original_connect(*args, **kwargs)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(sqlite3, "connect", observe_connect)
    page = _cold_store(env).list_close_available_plans(limit=1)
    assert page["scan_limit"] == 256 and page["scanned_count"] <= 256
    assert page["items"][0]["command_key"] == "sql-new"
    selects = [" ".join(sql.upper().split()) for sql in statements if sql.lstrip().upper().startswith("SELECT")]
    event_reads = [sql for sql in selects if "FROM HANDLE_EVENTS" in sql]
    assert event_reads, statements
    for sql in event_reads:
        # A key/sequence point lookup is bounded independently of LIMIT. A
        # range/ordered history query must explicitly cap the returned rows.
        point = re.search(r"\bWHERE\s+(?:\w+\.)?SEQ\s*=\s*\d+\b", sql)
        cap = re.search(r"\bLIMIT\s+(\d+)\b", sql)
        assert point or (cap and 1 <= int(cap.group(1)) <= 256), sql
        assert " OFFSET " not in sql, sql
    for sql in selects:
        if "FROM HANDLES" in sql or "FROM JOB_EVENTS" in sql:
            assert " WHERE " in sql or re.search(r"\bLIMIT\s+\d+\b", sql), sql
    assert not any("PRAGMA QUICK_CHECK" in sql.upper() for sql in statements)
