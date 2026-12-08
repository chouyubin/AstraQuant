"""CONTROLLED: historical Session pages retain provenance without authority."""

import base64
import json
import os
import re
import shutil
import sqlite3
from pathlib import Path

import pytest

from aq_next.paper_session import PaperSessionError, PaperSessionStore
from aq_next.paper_account_assembly import reassembly_session_archive_kind
from test_close_available_plan_pagination import (
    CONFIGURATION, _record_control, _record_plan, make_session,
)


@pytest.fixture
def archived_session(make_session):
    env = make_session()
    env.oldest_plan = _record_plan(env, "archived-oldest")
    _record_control(env, "archived-between")
    env.newest_plan = _record_plan(env, "archived-newest")
    old_meta, _ = env.store.load()
    env.archived_session_id = old_meta["session_id"]
    env.account_id = old_meta["account_id"]
    env.archive = env.profile / "paper-session.sqlite3.pre-reassembly"
    env.store = PaperSessionStore.create(
        env.profile, profile_lease=env.lease, ledger_state=env.ledger.snapshot(),
        strategy_version="PLAN-PAGE@2", configuration_digest=CONFIGURATION,
        jobs_path=env.coordinator.jobs_path, rebind=True, archive_path=env.archive,
    )
    env.store.bind_runtime_state(env.ledger.snapshot(), env.coordinator.jobs_path)
    return env


def _page(env, **kwargs):
    return PaperSessionStore.list_archived_close_available_plans(
        profile_lease=env.lease, account_id=env.account_id,
        archive_path=env.archive, **kwargs,
    )


def _stat_identity(path):
    value = path.stat()
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def _assert_historical_only(page):
    assert page["schema"] == "AQN-CLOSE-AVAILABLE-PLAN-PAGE/1"
    assert page["source"] == "ARCHIVED_SESSION"
    assert page["verification_status"] == "UNVERIFIED"
    assert page["verification_reasons"][:2] == [
        "ARCHIVE_SESSION_HEAD_UNANCHORED", "ARCHIVE_JOBS_HISTORY_UNVERIFIED",
    ]
    assert page["financial_state"] == "UNKNOWN"


def test_real_rebind_archive_pages_are_read_only_bounded_and_unverified(archived_session, monkeypatch):
    env = archived_session
    current = env.store.list_close_available_plans()
    assert current["items"] == [] and current["through"]["sequence"] == 0
    assert current["session_id"] != env.archived_session_id
    before = _stat_identity(env.archive)
    statements = []
    connections = []

    def forbidden(*_args, **_kwargs):
        raise AssertionError("archive projection entered a live Session/full-history writer")

    monkeypatch.setattr(PaperSessionStore, "open", classmethod(forbidden))
    monkeypatch.setattr(PaperSessionStore, "_read_verified", forbidden)
    monkeypatch.setattr(PaperSessionStore, "_record", forbidden)
    monkeypatch.setattr(PaperSessionStore, "record_close_available_plan", forbidden)
    original_connect = sqlite3.connect

    def observe_connect(database, *args, **kwargs):
        selected = str(database)
        assert os.path.normcase(selected.split("?")[0]) == os.path.normcase(env.archive.resolve().as_uri()), selected
        assert "mode=ro" in selected and kwargs.get("uri") is True
        connections.append(selected)
        db = original_connect(database, *args, **kwargs)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(sqlite3, "connect", observe_connect)
    first = _page(env, limit=1)
    _assert_historical_only(first)
    assert first["session_id"] == env.archived_session_id
    assert first["account_id"] == env.account_id
    assert first["file_identity"] == list(before)
    assert first["through"]["sequence"] == 3
    assert first["items"] == [{
        "sequence": 3, "command_key": "archived-newest", "record_status": "VALID",
        "plan": env.newest_plan,
    }]
    second = _page(env, cursor=first["next_cursor"], limit=1,
                   expected_file_identity=tuple(first["file_identity"]))
    _assert_historical_only(second)
    assert second["through"] == first["through"]
    assert second["items"] == [{
        "sequence": 1, "command_key": "archived-oldest", "record_status": "VALID",
        "plan": env.oldest_plan,
    }]
    assert second["next_cursor"] is None
    assert first["scanned_count"] == 1 and second["scanned_count"] == 2
    assert first["scan_limit"] == second["scan_limit"] == 256
    assert _stat_identity(env.archive) == before
    assert len(connections) == 2
    selects = [" ".join(sql.upper().split()) for sql in statements
               if sql.lstrip().upper().startswith("SELECT")]
    event_reads = [sql for sql in selects if "FROM HANDLE_EVENTS" in sql]
    assert event_reads
    for sql in event_reads:
        point = re.search(r"\bWHERE\s+(?:\w+\.)?SEQ\s*=\s*\d+\b", sql)
        cap = re.search(r"\bLIMIT\s+(\d+)\b", sql)
        assert point or (cap and 1 <= int(cap.group(1)) <= 256), sql
        assert " OFFSET " not in sql
    assert not any("PRAGMA QUICK_CHECK" in sql.upper() for sql in statements)
    assert not any(re.match(r"\s*(INSERT|UPDATE|DELETE|CREATE|REPLACE)\b", sql, re.I)
                   for sql in statements)


@pytest.mark.parametrize("damage", ["metadata", "middle_event"])
def test_archive_metadata_and_middle_chain_corruption_fail_closed(archived_session, damage):
    env = archived_session
    with sqlite3.connect(env.archive) as db:
        if damage == "metadata":
            body = json.loads(db.execute("SELECT body FROM metadata WHERE id=1").fetchone()[0])
            body["account_id"] = "damaged-account"
            db.execute("UPDATE metadata SET body=? WHERE id=1", (json.dumps(body),))
        else:
            db.execute("UPDATE handle_events SET body='{}' WHERE seq=2")
    with pytest.raises(PaperSessionError):
        _page(env, limit=20)


def test_archive_account_mismatch_refuses_but_original_other_profile_is_unverified(
    archived_session, make_session,
):
    env = archived_session
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_ACCOUNT_MISMATCH$"):
        PaperSessionStore.list_archived_close_available_plans(
            profile_lease=env.lease, account_id="another-account", archive_path=env.archive,
        )
    # Keep a genuine archived Session's metadata, handles and chain unchanged.
    # Its old profile binding is visible historical evidence, not authority for
    # the second profile's ledger or its current Session/jobs.
    other = make_session("other-profile", env.account_id)
    copied = other.profile / "paper-session.sqlite3.pre-reassembly"
    shutil.copy2(env.archive, copied)
    page = PaperSessionStore.list_archived_close_available_plans(
        profile_lease=other.lease, account_id=env.account_id, archive_path=copied,
    )
    _assert_historical_only(page)
    assert "ARCHIVE_PROFILE_BINDING_UNVERIFIED" in page["verification_reasons"]
    assert [item["record_status"] for item in page["items"]] == ["VALID", "VALID"]
    assert page["items"][0]["plan"] == env.newest_plan


def test_archive_cursor_tampering_cannot_choose_an_unverified_predecessor(archived_session):
    env = archived_session
    cursor = _page(env, limit=1)["next_cursor"]
    encoded, signature = cursor.split(".")
    original = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    for field, value in (("before_sequence", 1), ("expected_digest", "f" * 64),
                         ("account_id", "forged-account")):
        payload = dict(original)
        payload[field] = value
        changed = base64.urlsafe_b64encode(json.dumps(
            payload, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")).decode("ascii").rstrip("=") + "." + signature
        with pytest.raises(PaperSessionError):
            _page(env, cursor=changed, limit=1)


def test_archive_rejects_each_sqlite_sidecar(archived_session):
    env = archived_session
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(env.archive) + suffix)
        sidecar.write_bytes(b"controlled unresolved sidecar")
        try:
            with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_SIDECAR_UNRESOLVED$"):
                _page(env)
        finally:
            sidecar.unlink()


def test_archive_rejects_a_real_symbolic_link(archived_session):
    env = archived_session
    link = env.profile / ("paper-session.sqlite3.pre-reassembly-" + "b" * 64)
    try:
        link.symlink_to(env.archive)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("Windows denies symbolic-link creation without the required privilege")
        raise
    with pytest.raises(PaperSessionError):
        PaperSessionStore.list_archived_close_available_plans(
            profile_lease=env.lease, account_id=env.account_id, archive_path=link,
        )


def test_archive_replacement_invalidates_frozen_page_identity(archived_session):
    env = archived_session
    first = _page(env, limit=1)
    replacement = env.profile / "controlled-replacement.sqlite3"
    shutil.copy2(env.archive, replacement)
    assert replacement.resolve().parent == env.archive.resolve().parent == env.profile.resolve()
    os.replace(replacement, env.archive)
    assert _stat_identity(env.archive) != tuple(first["file_identity"])
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED$"):
        _page(env, cursor=first["next_cursor"], limit=1,
              expected_file_identity=tuple(first["file_identity"]))


def test_archive_stat_change_during_read_is_rejected(archived_session, monkeypatch):
    env = archived_session
    original_connect = sqlite3.connect
    changed = []

    def connect_then_change_file_stat(database, *args, **kwargs):
        db = original_connect(database, *args, **kwargs)
        if (os.path.normcase(str(database).split("?")[0])
                == os.path.normcase(env.archive.resolve().as_uri()) and not changed):
            value = env.archive.stat()
            os.utime(env.archive, ns=(value.st_atime_ns, value.st_mtime_ns + 1_000_000_000))
            changed.append(True)
        return db

    monkeypatch.setattr(sqlite3, "connect", connect_then_change_file_stat)
    with pytest.raises(PaperSessionError):
        _page(env)
    assert changed == [True]


def test_archive_inspection_exposes_only_safe_metadata_without_plan_scan(archived_session, monkeypatch):
    env = archived_session
    before = _stat_identity(env.archive)
    statements = []
    connections = []
    original_connect = sqlite3.connect

    def forbidden(*_args, **_kwargs):
        raise AssertionError("metadata inspection entered a full reader or writer")

    monkeypatch.setattr(PaperSessionStore, "open", classmethod(forbidden))
    monkeypatch.setattr(PaperSessionStore, "_read_verified", forbidden)
    monkeypatch.setattr(PaperSessionStore, "_record", forbidden)
    monkeypatch.setattr(PaperSessionStore, "list_archived_close_available_plans", classmethod(forbidden))

    def observe_connect(database, *args, **kwargs):
        selected = str(database)
        assert os.path.normcase(selected.split("?")[0]) == os.path.normcase(env.archive.resolve().as_uri())
        assert "mode=ro" in selected and kwargs.get("uri") is True
        connections.append(selected)
        db = original_connect(database, *args, **kwargs)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(sqlite3, "connect", observe_connect)
    result = PaperSessionStore.inspect_archived_close_available_session(
        profile_lease=env.lease, account_id=env.account_id, archive_path=env.archive,
    )
    assert set(result) == {
        "schema", "source", "account_id", "session_id", "configuration_digest",
        "profile_binding_matched", "through", "file_identity", "verification_status",
        "verification_reasons", "financial_state",
    }
    assert result["schema"] == "AQN-ARCHIVED-CLOSE-AVAILABLE-SESSION/1"
    assert result["source"] == "ARCHIVED_SESSION" and result["session_id"] == env.archived_session_id
    assert result["account_id"] == env.account_id and result["configuration_digest"] == CONFIGURATION
    assert result["profile_binding_matched"] is True
    assert result["verification_status"] == "UNVERIFIED" and result["financial_state"] == "UNKNOWN"
    assert result["verification_reasons"] == [
        "ARCHIVE_SESSION_HEAD_UNANCHORED", "ARCHIVE_JOBS_HISTORY_UNVERIFIED",
    ]
    assert result["through"]["sequence"] == 3 and result["file_identity"] == list(before)
    encoded = json.dumps(result)
    assert "jobs_binding_token" not in encoded and str(env.archive) not in encoded
    assert "archived-oldest" not in encoded and "archived-newest" not in encoded
    assert len(connections) == 1 and _stat_identity(env.archive) == before
    selects = [" ".join(sql.upper().split()) for sql in statements if sql.lstrip().upper().startswith("SELECT")]
    event_reads = [sql for sql in selects if "FROM HANDLE_EVENTS" in sql]
    assert len(event_reads) == 1 and event_reads[0].endswith("ORDER BY SEQ DESC LIMIT 1")
    assert not any("FROM HANDLES" in sql for sql in selects)
    assert not any("PRAGMA QUICK_CHECK" in sql.upper() for sql in statements)
    assert not any(re.match(r"\s*(INSERT|UPDATE|DELETE|CREATE|REPLACE)\b", sql, re.I)
                   for sql in statements)


def test_archive_directory_sidecar_budget_and_frozen_proof(archived_session):
    env = archived_session
    renamed_sidecar = env.profile / ("paper-session.sqlite3-wal.pre-reassembly-" + "a" * 64 + "-2")
    assert reassembly_session_archive_kind(renamed_sidecar.name) == "SESSION_SIDECAR"
    renamed_sidecar.write_bytes(b"controlled unresolved archived WAL")
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_SIDECAR_UNRESOLVED$"):
        _page(env)
    renamed_sidecar.unlink()
    for index in range(257):
        (env.profile / f"unrelated-entry-{index:03d}.txt").write_bytes(b"")
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_DIRECTORY_SCAN_REQUIRED$"):
        _page(env)

    # Model the caller's completed directory scan with the real original
    # classifier, then pass its current tuple. No Session/financial gate is
    # patched and no stale tuple is treated as proof of a later directory.
    entries = list(env.profile.iterdir())
    assert len(entries) > 256
    assert all(reassembly_session_archive_kind(entry.name) != "SESSION_SIDECAR" for entry in entries)
    value = env.profile.stat()
    proof = (value.st_dev, value.st_ino, value.st_mtime_ns, value.st_ctime_ns)
    page = _page(env, archive_directory_identity=proof)
    _assert_historical_only(page)
    assert len(page["items"]) == 2
    (env.profile / "new-entry-after-directory-proof.txt").write_bytes(b"directory changed")
    value = env.profile.stat()
    assert (value.st_dev, value.st_ino, value.st_mtime_ns, value.st_ctime_ns) != proof
    with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_DIRECTORY_CHANGED$"):
        _page(env, archive_directory_identity=proof)


def test_oversized_archive_metadata_or_event_hits_read_budget(archived_session):
    env = archived_session
    with sqlite3.connect(env.archive) as db:
        original_metadata = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()[0]
    oversized = "x" * (256 * 1024 + 1)
    for target in ("metadata", "head-event"):
        with sqlite3.connect(env.archive) as db:
            if target == "metadata":
                db.execute("UPDATE metadata SET body=? WHERE id=1", (oversized,))
            else:
                db.execute("UPDATE metadata SET body=? WHERE id=1", (original_metadata,))
                db.execute("UPDATE handle_events SET body=? WHERE seq=3", (oversized,))
        for reader in (
            PaperSessionStore.inspect_archived_close_available_session,
            PaperSessionStore.list_archived_close_available_plans,
        ):
            with pytest.raises(PaperSessionError, match="^PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED$") as failure:
                reader(profile_lease=env.lease, account_id=env.account_id, archive_path=env.archive)
            assert isinstance(failure.value.__cause__, sqlite3.Error)
            assert failure.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_TOOBIG
