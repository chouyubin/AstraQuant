"""Controlled reassembly archive discovery, bounded scans, and stale locators."""

import os
from copy import deepcopy
from types import SimpleNamespace

import pytest

import aq_next.execution.close_available_archives as archives
from aq_next.paper_account_assembly import _next_reassembly_archive_path
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.profile_lease import ProfileLeaseError
from test_close_available_directory import _legacy_plan
from test_close_available_preview_chain import make_env, _reopen


def _forbidden(*_args, **_kwargs):
    raise AssertionError("archive discovery must not read current finances or execute/recover Runtime work")


def _archived_env(make_env):
    env = make_env()
    _legacy_plan(env, "shared-command-key")
    _legacy_plan(env, "old-session-only")
    old_store = env.runtime._session_store
    old_metadata = old_store.load()[0]
    old_bytes = old_store.path.read_bytes()
    archive_path = _next_reassembly_archive_path(old_store.path, "controlled-archive-reassembly")
    PaperSessionStore.create(
        env.profile, profile_lease=env.lease, ledger_state=env.ledger.snapshot(),
        strategy_version="CLOSE-TEST@2", configuration_digest="1" * 64,
        jobs_path=env.raw.jobs_path, rebind=True, archive_path=archive_path,
    )
    current, ledger, store = _reopen(env, strategy_version="CLOSE-TEST@2", configuration_digest="1" * 64)
    env.runtime, env.ledger = current, ledger
    env.raw = getattr(current._coordinator, "_coordinator", current._coordinator)
    _legacy_plan(env, "shared-command-key")
    _legacy_plan(env, "current-session-only")
    metadata = store.load()[0]
    assert metadata["session_id"] != old_metadata["session_id"]
    assert metadata["jobs_binding_token"] != old_metadata["jobs_binding_token"]
    assert archive_path.read_bytes() == old_bytes
    env.archive_path, env.old_session_id = archive_path, old_metadata["session_id"]
    env.current_session_id, env.account_id = metadata["session_id"], metadata["account_id"]
    return env


def _discover(catalog, env, *, cursor=None, limit=20, account_id=None):
    return catalog.discover(
        env.profile, profile_lease=env.lease,
        account_id=account_id or env.account_id, cursor=cursor, limit=limit,
    )


def _read(catalog, env, archive_ref, *, account_id=None):
    return catalog.read(
        env.profile, profile_lease=env.lease, account_id=account_id or env.account_id,
        archive_ref=archive_ref,
    )


@pytest.mark.parametrize("projection", ["original", "nine_instruments", "corrupt"])
def test_archive_export_retains_full_plan_separately_from_summary(make_env, monkeypatch, projection):
    env = _archived_env(make_env)
    catalog = archives._ArchiveCatalog()
    selected = _all_archives(catalog, env)[0]
    before = env.archive_path.read_bytes()
    original_reader = PaperSessionStore.list_archived_close_available_plans
    expected = {}

    def controlled_page(**kwargs):
        page = original_reader(**kwargs)
        for row in page["items"]:
            if projection == "nine_instruments":
                # Controlled page projection only: do not invent financial
                # holdings or alter the retained source Session.
                row["plan"]["items"] = [
                    {"instrument_id": f"CN.SH.60000{index}", "held_quantity": 100,
                     "planned_quantity": 100, "children": [{"quantity": 100}]}
                    for index in range(9)
                ]
            elif projection == "corrupt":
                row["record_status"] = "CORRUPT"
                row["error_code"] = "CLOSE_AVAILABLE_PLAN_INVALID"
                row.pop("plan", None)
            expected[row["sequence"]] = deepcopy(row.get("plan"))
        return page

    monkeypatch.setattr(PaperSessionStore, "list_archived_close_available_plans", controlled_page)
    monkeypatch.setattr(env.ledger, "snapshot", _forbidden)
    page = _read(catalog, env, selected["archive_ref"])
    assert page["verification_status"] == "UNVERIFIED"
    for item in page["items"]:
        assert item["plan"] == expected[item["sequence"]]
        assert item["status"] == "UNKNOWN" and item["result_locator"] is None
        assert item["ledger_version"] is None and item["current_result_available"] is False
        if projection == "nine_instruments":
            assert len(item["plan"]["items"]) == 9
            assert len(item["summary"]["instruments"]) == 8
            assert item["summary"]["instruments_truncated"] is True
        elif projection == "corrupt":
            assert item["plan"] is None and item["summary"] is None
        if item["summary"] is not None:
            assert item["summary"]["estimated_fee_total"] is None
    assert env.archive_path.read_bytes() == before


def _all_archives(catalog, env, *, limit=20):
    cursor, items = None, []
    for _ in range(20):
        page = _discover(catalog, env, cursor=cursor, limit=limit)
        assert 0 <= page["scanned_count"] <= 256 and page["scan_limit"] == 256
        items.extend(page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            return items
    raise AssertionError("small controlled directory did not terminate")


def _one_ref(catalog, env):
    page = _discover(catalog, env, limit=1)
    assert len(page["items"]) == 1 and page["items"][0]["plan_readable"] is True, page
    assert page["next_cursor"] is not None
    return page["items"][0]["archive_ref"], page["next_cursor"]


def test_original_reassembly_archive_is_unknown_and_separate_from_current_session(make_env, monkeypatch):
    env = _archived_env(make_env)
    catalog = archives._ArchiveCatalog()
    monkeypatch.setattr(archives, "_CATALOG", catalog)
    paths = (env.archive_path, env.runtime._session_store.path, env.raw.jobs_path, env.ledger.path)
    before = {path: path.read_bytes() for path in paths}
    current_page = env.runtime.list_close_available_results(limit=20)
    assert {item["command_key"] for item in current_page["items"]} == {"shared-command-key", "current-session-only"}

    with monkeypatch.context() as scope:
        for name in ("snapshot", "_read_connection", "_transaction"):
            scope.setattr(env.ledger, name, _forbidden)
        for name in (
            "submit_manual_order", "close_available", "confirm_close_available_preview",
            "prepare_close_available_replay", "_restore_persistent_handles",
            "_finalize_recovery_repairs", "_assert_runtime_active", "read_close_available_result",
        ):
            scope.setattr(env.runtime, name, _forbidden)
        scope.setattr(env.runtime._session_store, "load", _forbidden)
        directory = env.runtime.list_close_available_archives(limit=20)
        assert directory["schema"] == "AQN-CLOSE-AVAILABLE-ARCHIVE-DIRECTORY/1"
        assert len(directory["items"]) == 1
        archive = directory["items"][0]
        assert archive["plan_readable"] is True and archive["verification_status"] == "UNVERIFIED"
        assert archive["session_id"] == env.old_session_id
        page = env.runtime.list_archived_close_available_results(archive_ref=archive["archive_ref"], limit=20)
    assert page["source"] == "ARCHIVED_SESSION" and page["read_only"] is True
    assert page["verification_status"] == "UNVERIFIED"
    assert page["verification_reasons"]
    assert page["session_id"] == env.old_session_id != current_page["session_id"]
    assert page["financial_state_scope"] == "ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN"
    assert {item["command_key"] for item in page["items"]} == {"shared-command-key", "old-session-only"}
    old_shared = next(row for row in page["items"] if row["command_key"] == "shared-command-key")
    current_shared = next(row for row in current_page["items"] if row["command_key"] == "shared-command-key")
    assert old_shared["state_digest"] != current_shared["state_digest"]
    for item in page["items"]:
        assert item["verification_status"] == "UNVERIFIED" and item["status"] == "UNKNOWN"
        assert item["current_result_available"] is False and item["ledger_version"] is None
        assert item["result_locator"] is None
        assert item["archive_locator"]["session_id"] == env.old_session_id
        assert item["error_code"] == "ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE"
        for name in ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                     "terminal_without_fill_quantity", "residual_quantity", "estimated_fee_total"):
            assert item["summary"][name] is None
    assert {path: path.read_bytes() for path in paths} == before


def test_two_phase_scan_is_bounded_and_latest_cursor_replay_does_not_advance(make_env, monkeypatch):
    env = _archived_env(make_env)
    catalog = archives._ArchiveCatalog()
    # The archive occurs first; it cannot be exposed before all later names
    # have passed sidecar preflight. Nonmatching entries are counted too.
    names = [env.archive_path.name] + [f"unrelated-{index}.txt" for index in range(601)]
    iterators = []

    class CountingIterator:
        def __init__(self):
            self.index, self.closed = 0, False

        def __iter__(self):
            return self

        def __next__(self):
            if self.index >= len(names):
                raise StopIteration
            entry = SimpleNamespace(name=names[self.index])
            self.index += 1
            return entry

        def close(self):
            self.closed = True

    def scan(_path):
        iterator = CountingIterator()
        iterators.append(iterator)
        return iterator

    original_inspect = PaperSessionStore.inspect_archived_close_available_session
    inspect_calls = []
    errors = []
    original_error_code = archives._error_code

    def capture_error(error):
        errors.append(repr(error))
        return original_error_code(error)

    def inspect(**kwargs):
        assert iterators[0].index == len(names) and iterators[0].closed
        inspect_calls.append(kwargs["archive_path"])
        return original_inspect(**kwargs)

    # Replace only the catalogue enumerator; original Session/path guards keep
    # their real os.scandir context managers and filesystem checks.
    monkeypatch.setattr(archives, "os", SimpleNamespace(scandir=scan))
    monkeypatch.setattr(PaperSessionStore, "inspect_archived_close_available_session", inspect)
    monkeypatch.setattr(archives, "_error_code", capture_error)
    first = _discover(catalog, env, limit=1)
    assert first["items"] == [] and first["scanned_count"] == 256
    assert first["scan_phase"] == "SIDECAR_PREFLIGHT" and inspect_calls == []
    second = _discover(catalog, env, cursor=first["next_cursor"], limit=1)
    assert second["items"] == [] and second["scanned_count"] == 256
    positions = [item.index for item in iterators]
    assert _discover(catalog, env, cursor=first["next_cursor"], limit=1) == second
    assert [item.index for item in iterators] == positions
    items, cursor = [], second["next_cursor"]
    for _ in range(10):
        before = sum(item.index for item in iterators)
        page = _discover(catalog, env, cursor=cursor, limit=1)
        assert sum(item.index for item in iterators) - before == page["scanned_count"] <= 256
        items.extend(page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert cursor is None and len(items) == 1 and items[0]["plan_readable"] is True, errors
    assert len(iterators) == 2 and all(item.index == len(names) and item.closed for item in iterators)
    assert inspect_calls == [env.archive_path]
    with pytest.raises(archives.CloseAvailableArchiveError, match="CURSOR_EXPIRED"):
        _discover(catalog, env, cursor=first["next_cursor"], limit=1)


def test_original_reassembly_sidecar_blocks_every_base_without_inspection(make_env, monkeypatch):
    env = _archived_env(make_env)
    other = env.profile / ("paper-session.sqlite3.pre-reassembly-" + "1" * 64)
    other.write_bytes(env.archive_path.read_bytes())
    sidecar = env.profile / "paper-session.sqlite3-wal.pre-reassembly"
    sidecar.write_bytes(b"controlled unresolved historical WAL")
    before = {path: path.read_bytes() for path in (env.archive_path, other, sidecar)}
    monkeypatch.setattr(PaperSessionStore, "inspect_archived_close_available_session", _forbidden)
    items = _all_archives(archives._ArchiveCatalog(), env, limit=1)
    assert len(items) == 2
    for item in items:
        assert item["archive_ref"] is None and item["plan_readable"] is False
        assert item["verification_status"] == "UNVERIFIED"
        assert item["error_code"] == "ARCHIVE_SIDECAR_UNRESOLVED"
    assert {path: path.read_bytes() for path in before} == before


def test_archive_locators_reject_changed_scope_files_directory_expiry_and_released_lease(make_env):
    env = _archived_env(make_env)
    clock = SimpleNamespace(value=0.0)
    catalog = archives._ArchiveCatalog(clock=lambda: clock.value)
    reference, cursor = _one_ref(catalog, env)
    with pytest.raises(archives.CloseAvailableArchiveError, match="REF_INVALID"):
        _read(catalog, env, reference, account_id="another-account")
    with pytest.raises(archives.CloseAvailableArchiveError, match="CURSOR_INVALID"):
        _discover(catalog, env, cursor=cursor, limit=1, account_id="another-account")
    for _ in range(4):
        _one_ref(catalog, env)
    assert len(catalog.scans) == archives.MAX_ACCOUNT_SCANS == 4
    with pytest.raises(archives.CloseAvailableArchiveError, match="CURSOR_EXPIRED"):
        _discover(catalog, env, cursor=cursor, limit=1)
    clock.value = archives.TTL_SECONDS + 1
    with pytest.raises(archives.CloseAvailableArchiveError, match="REF_EXPIRED"):
        _read(catalog, env, reference)

    # Mutations are confined to explicitly named, test-created files.
    added = env.profile / "archive-directory-test-added.txt"
    renamed = env.profile / "archive-directory-test-renamed.txt"
    for action in ("add", "rename", "delete"):
        current = archives._ArchiveCatalog()
        reference, cursor = _one_ref(current, env)
        if action == "add":
            added.write_text("controlled directory change", encoding="utf-8")
        elif action == "rename":
            assert added.resolve().parent == env.profile.resolve()
            added.rename(renamed)
        else:
            assert renamed.resolve().parent == env.profile.resolve()
            renamed.unlink()
        with pytest.raises(archives.CloseAvailableArchiveError, match="DIRECTORY_CHANGED"):
            _read(current, env, reference)
        with pytest.raises(archives.CloseAvailableArchiveError, match="DIRECTORY_CHANGED"):
            _discover(current, env, cursor=cursor, limit=1)

    current = archives._ArchiveCatalog()
    reference, _cursor = _one_ref(current, env)
    original_bytes = env.archive_path.read_bytes()
    old_stat = env.archive_path.stat()
    os.utime(env.archive_path, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 1_000_000_000))
    with pytest.raises(archives.CloseAvailableArchiveError, match="FILE_CHANGED|DIRECTORY_CHANGED"):
        _read(current, env, reference)
    assert env.archive_path.read_bytes() == original_bytes

    current = archives._ArchiveCatalog()
    reference, cursor = _one_ref(current, env)
    env.lease.close()
    with pytest.raises(ProfileLeaseError):
        _read(current, env, reference)
    with pytest.raises(ProfileLeaseError):
        _discover(current, env, cursor=cursor, limit=1)


def test_sidecar_only_directory_is_explicitly_blocked_without_archive_reads(make_env, monkeypatch):
    env = make_env()
    sidecar = env.profile / "paper-session.sqlite3-wal.pre-reassembly"
    sidecar.write_bytes(b"controlled orphan archive WAL without any base archive")
    catalog = archives._ArchiveCatalog()
    monkeypatch.setattr(archives, "_CATALOG", catalog)
    paths = (sidecar, env.runtime._session_store.path, env.raw.jobs_path, env.ledger.path)
    before = {path: path.read_bytes() for path in paths}
    archive_reads = []

    def forbidden_archive_read(**kwargs):
        archive_reads.append(kwargs)
        raise AssertionError("orphan sidecar discovery must not inspect or read a Session archive")

    with monkeypatch.context() as scope:
        scope.setattr(PaperSessionStore, "inspect_archived_close_available_session", forbidden_archive_read)
        scope.setattr(PaperSessionStore, "list_archived_close_available_plans", forbidden_archive_read)
        for name in ("snapshot", "_read_connection", "_transaction"):
            scope.setattr(env.ledger, name, _forbidden)
        page = env.runtime.list_close_available_archives(limit=20)
    assert page["scan_phase"] == "COMPLETE" and page["next_cursor"] is None
    assert page["items"] == []
    assert page["readiness"] == "UNVERIFIED_BLOCKED"
    assert page["discovery_issues"] == ["ARCHIVE_SIDECAR_UNRESOLVED"]
    assert archive_reads == []
    assert {path: path.read_bytes() for path in paths} == before


def test_archive_discovery_does_not_register_persistent_lease_leaves(make_env, monkeypatch):
    """Temporary archive candidates must not grow the live store namespace."""
    env = _archived_env(make_env)
    original_bytes = env.archive_path.read_bytes()
    for index in range(24):
        name = "paper-session.sqlite3.pre-reassembly-" + format(index + 1, "064x")
        (env.profile / name).write_bytes(original_bytes)
    catalog = archives._ArchiveCatalog()
    original_bindings = dict(env.lease._store_path_bindings)

    def forbidden_store_binding(*_args, **_kwargs):
        raise AssertionError("temporary archive registered a permanent financial store leaf")

    monkeypatch.setattr(env.lease, "assert_store_path", forbidden_store_binding)
    items = _all_archives(catalog, env)
    assert len(items) == 25
    assert all(item["plan_readable"] for item in items)
    for item in (items[0], items[-1]):
        page = _read(catalog, env, item["archive_ref"])
        assert page["verification_status"] == "UNVERIFIED"
        assert page["financial_state_scope"] == "ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN"
        assert all(row["current_result_available"] is False for row in page["items"])
    assert env.lease._store_path_bindings == original_bindings
    assert env.archive_path.read_bytes() == original_bytes
