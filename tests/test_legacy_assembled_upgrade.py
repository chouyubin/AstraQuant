"""Windows cold legacy Paper capture and original-location recovery."""
from __future__ import annotations

from contextlib import closing
import os
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from aq_next import desktop
from aq_next.native_installer import NativeInstallError
from aq_next.paper_account import initialize_account
from aq_next.paper_account_assembly import RECEIPT_NAME, assemble_account_siblings, inspect_account_assembly
from aq_next.paper_account_config import save_account_configuration
from aq_next.persistence import legacy_assembled_upgrade as legacy_upgrade
from aq_next.persistence import preassembly_upgrade as preassembly
from aq_next.persistence.legacy_assembled_upgrade import (
    LegacyAssembledUpgradeError,
    capture_legacy_assembled_upgrade,
    is_legacy_assembled_upgrade,
    restore_legacy_assembled_upgrade,
)
from aq_next.persistence.preassembly_upgrade import PreassemblyUpgradeDetail, PreassemblyUpgradeError
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_account_assembly import _config_payload


pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows current-user DPAPI and writer exclusion")


@pytest.fixture
def assembled(tmp_path, monkeypatch):
    root = tmp_path / "data"
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(root))
    profile = root / "profile"
    profile.mkdir(parents=True)
    with ProfileLease.acquire(profile) as lease:
        initialize_account(profile, lease, command_key="setup-legacy", initial_cash="88000.00",
                           precommit_guard=lambda: None)
        save_account_configuration(
            profile, profile_lease=lease, command_key="configure-legacy", configuration=_config_payload(),
        )
        assemble_account_siblings(profile, lease, command_key="assemble-legacy")
    assert not (profile / "paper-profile.json").exists()
    return profile


def _capture(profile: Path) -> Path:
    with ProfileLease.acquire(profile) as lease:
        result = capture_legacy_assembled_upgrade(lease)
    assert result["can_continue"] and result["capture_succeeded"]
    return profile.parent / "preassembly-upgrade-backups" / result["bundle_ref"]


def test_capture_keeps_mixed_legacy_assets_and_restores_original_bytes(assembled):
    expected = inspect_account_assembly(assembled)
    assets = {
        "personal-weixin/managed-runtime/unrecognized/opaque-future-state": b"opaque-synthetic-weixin",
        "local-sandbox-paper/team-origin-account.json": b"{\"synthetic\": true}",
        "local-sandbox-paper/origin-account.json": b"{\"origin\": \"legacy\"}",
        "local-sandbox-paper/execution-quotes/authorization.json": b"synthetic authorization",
        "imports/retained-receipt.txt": b"synthetic import receipt",
    }
    for name, content in assets.items():
        target = assembled / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    for name in ("webview2-user-data", "personal-weixin/runtime-tools"):
        directory = assembled / name
        directory.mkdir()
        (directory / "recreatable.txt").touch()
    quotes = assembled / "local-sandbox-paper" / "execution-quotes"
    snapshots = quotes / "snapshots"
    snapshots.mkdir()
    (snapshots / "600000.SH.json").write_bytes(b"synthetic stale snapshot")
    (snapshots / (".600000.SH.json." + "a" * 32 + ".tmp")).touch()
    (quotes / (".authorization.json." + "a" * 32 + ".tmp")).touch()
    database = assembled / "imports" / "fixture.sqlite3"
    with closing(sqlite3.connect(database)) as db:
        db.execute("CREATE TABLE receipt (id INTEGER)")
    # Crash-style orphaned committed WAL from a copied, consistent SQLite family.
    scratch = assembled.parent / "scratch.sqlite3"
    with closing(sqlite3.connect(scratch)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("CREATE TABLE receipt (id INTEGER)")
        db.execute("INSERT INTO receipt VALUES (42)")
        db.commit()
        for suffix in ("", "-wal", "-shm"):
            raw = Path(str(scratch) + suffix).read_bytes()
            Path(str(database) + suffix).write_bytes(raw)
            assets["imports/fixture.sqlite3" + suffix] = raw

    bundle = _capture(assembled)
    assert is_legacy_assembled_upgrade(bundle)
    assert b"opaque-synthetic-weixin" not in bundle.read_bytes()
    for name, content in assets.items():
        assert (assembled / name).read_bytes() == content
    with pytest.raises(LegacyAssembledUpgradeError, match="TARGET_OCCUPIED"):
        restore_legacy_assembled_upgrade(bundle)

    assembled.rename(assembled.parent / "saved-original")
    restore_legacy_assembled_upgrade(bundle)
    assert inspect_account_assembly(assembled) == expected
    assert not (assembled / "paper-profile.json").exists()
    assert not (assembled / "webview2-user-data").exists()
    assert not (assembled / "personal-weixin/runtime-tools").exists()
    assert list(snapshots.iterdir()) == []
    assert not list(quotes.glob("*.tmp"))
    for name, content in assets.items():
        assert (assembled / name).read_bytes() == content
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT id FROM receipt").fetchall() == [(42,)]


def test_capture_ignores_parent_mtime_change_from_excluded_cache(assembled, monkeypatch):
    runtime = assembled / "personal-weixin" / "managed-runtime" / ("9" * 32)
    runtime.mkdir(parents=True)
    original_verify = legacy_upgrade._verify_assembly

    def verify_after_cache_write(view):
        if view.name == "identity":
            before = runtime.stat()
            (runtime / "shutdown.log").touch()
            os.utime(runtime, ns=(before.st_atime_ns, before.st_mtime_ns + 2_000_000_000))
            assert runtime.stat().st_mtime_ns != before.st_mtime_ns
        return original_verify(view)

    monkeypatch.setattr(legacy_upgrade, "_verify_assembly", verify_after_cache_write)
    with ProfileLease.acquire(assembled) as lease:
        result = capture_legacy_assembled_upgrade(lease, _retry_delays=())
    assert result["capture_succeeded"]


@pytest.mark.parametrize("release_writer", [True, False], ids=["transient", "persistent"])
def test_refuses_active_sqlite_writer_without_publishing(assembled, monkeypatch, release_writer):
    target = assembled / "activity.sqlite3"
    store = assembled.parent / "preassembly-upgrade-backups"
    delays = (0.35, 0.7, 1.2)
    waited = []
    with closing(sqlite3.connect(target)) as writer:
        writer.execute("CREATE TABLE activity (id INTEGER)")
        writer.execute("INSERT INTO activity VALUES (1)")

        def sleep(delay):
            assert not list(store.glob("preassembly-backup-*"))
            waited.append(delay)
            if release_writer:
                writer.commit()
                writer.close()

        monkeypatch.setattr(legacy_upgrade, "time", SimpleNamespace(sleep=sleep))
        with ProfileLease.acquire(assembled) as lease:
            if release_writer:
                result = capture_legacy_assembled_upgrade(lease, _retry_delays=delays)
                assert (store / result["bundle_ref"]).is_file()
            else:
                with pytest.raises(LegacyAssembledUpgradeError, match="SOURCE_BUSY_OR_UNSAFE"):
                    capture_legacy_assembled_upgrade(lease, _retry_delays=delays)
                assert not list(store.glob("preassembly-backup-*"))
    assert waited == list(delays[:1] if release_writer else delays)


def test_refuses_forged_assembly_receipt_without_publishing(assembled):
    (assembled / RECEIPT_NAME).write_bytes(b"{}")
    with pytest.raises(PreassemblyUpgradeError, match="PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED") as caught:
        _capture(assembled)
    assert caught.value.detail is PreassemblyUpgradeDetail.ACCOUNT_CONFIGURATION_INVALID
    assert not list((assembled.parent / "preassembly-upgrade-backups").glob("preassembly-backup-*"))


def test_native_upgrade_entry_validates_paper_wal_in_copy_and_restores_it(assembled, monkeypatch):
    monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    expected = inspect_account_assembly(assembled)
    ledger = assembled / "paper.sqlite3"
    scratch = assembled.parent / "paper-copy.sqlite3"
    scratch.write_bytes(ledger.read_bytes())
    original = {}
    with closing(sqlite3.connect(scratch)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("PRAGMA user_version=42")
        for suffix in ("", "-wal", "-shm"):
            name = "paper.sqlite3" + suffix
            original[name] = Path(str(scratch) + suffix).read_bytes()
            (assembled / name).write_bytes(original[name])

    original_verify = legacy_upgrade._verify_assembly

    def verify_without_copied_shm(view):
        assert (view / "paper.sqlite3-wal").read_bytes() == original["paper.sqlite3-wal"]
        assert not (view / "paper.sqlite3-shm").exists()
        return original_verify(view)

    monkeypatch.setattr(legacy_upgrade, "_verify_assembly", verify_without_copied_shm)
    prepared = desktop._prepare_existing_profiles([])
    assert prepared["status"] == "SUCCEEDED", prepared
    reference = prepared["profiles"][0]["bundle_ref"]
    assert all((assembled / name).read_bytes() == content for name, content in original.items())
    assembled.rename(assembled.parent / "saved-native-original")
    with pytest.raises(SystemExit) as restored:
        desktop.main(["--aqn-restore-preassembly-upgrade", reference])
    assert restored.value.code == 0
    assert all((assembled / name).read_bytes() == content for name, content in original.items())
    with closing(sqlite3.connect(ledger)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (42,)
        assert db.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",)
    assert inspect_account_assembly(assembled) == expected


def _make_junction(link: Path, target: Path) -> None:
    import subprocess

    link.parent.mkdir(parents=True, exist_ok=True)
    target.mkdir(parents=True, exist_ok=True)
    completed = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],
        capture_output=True, text=True, check=False,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_capture_skips_weixin_runtime_cache_with_windows_junction(assembled):
    expected = inspect_account_assembly(assembled)
    runtime_dir = assembled / "personal-weixin" / "managed-runtime" / ("9" * 32)
    durable = {
        "personal-weixin/state.json": b'{"enabled":true}',
        "personal-weixin/connection.json": b'{"token":"synthetic"}',
        f"personal-weixin/managed-runtime/{'9' * 32}/openclaw-weixin/accounts.json": b'{"accounts":["demo"]}',
        f"personal-weixin/managed-runtime/{'9' * 32}/openclaw-weixin/accounts/demo.json": b'{"token":"synthetic"}',
        f"personal-weixin/managed-runtime/{'9' * 32}/channel-extension/sync-cursor.json": b'{"cursor":"ok"}',
    }
    for rel, content in durable.items():
        path = assembled / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    # Real npm/OpenClaw plugin builds leave directory junctions inside managed-runtime/<hex>/tmp/.
    junction_target = assembled.parent / "external-npm-target"
    (junction_target / "pkg").mkdir(parents=True, exist_ok=True)
    _make_junction(
        runtime_dir / "tmp" / "plugin-captures" / "build-1" / "node_modules" / "openclaw",
        junction_target,
    )
    transient = (
        "openclaw.json", "openclaw.json.bak.5", "openclaw.json.bak.9", "shutdown.log", "runtime.lock",
        "worker.pid", "config.tmp", "openclaw-weixin/ref-messages.sqlite-wal",
        "openclaw-weixin/other.sqlite-shm", "openclaw-weixin/connection.lock", "openclaw-weixin/session.tmp",
    )
    for rel in transient:
        (runtime_dir / rel).write_bytes(b"synthetic transient cache")

    bundle = _capture(assembled)
    assembled.rename(assembled.parent / "saved-junction-original")
    restore_legacy_assembled_upgrade(bundle)

    assert inspect_account_assembly(assembled) == expected
    for rel, content in durable.items():
        assert (assembled / rel).read_bytes() == content
    assert not (runtime_dir / "tmp").exists()
    assert all(not (runtime_dir / rel).exists() for rel in transient)


def test_sandbox_capture_retries_busy_file_and_roundtrips_v3_workspace(tmp_path, monkeypatch):
    from aq_next.local_sandbox_paper import LocalSandboxStore

    root = tmp_path / "data"
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(root))
    profile = root / "profile"
    profile.mkdir(parents=True)
    LocalSandboxStore(profile).enable(initial_cash="88000.00")
    workspace = profile / "workspace"
    assets = {
        "memory/notes.json": b'{"note":"fixture"}',
        "symbols/600000.SH/history.jsonl": b'{"close":10}\n',
        "strategies/rules.json": b'{"rules":[]}',
        "dispatch_tasks.json": b'{"tasks":[]}',
    }
    for rel, content in assets.items():
        path = workspace / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    (workspace / "factors").mkdir()

    original_open = preassembly._open_owned_file
    busy = []

    def open_after_transient_busy(path, *, stage):
        if path == workspace / "dispatch_tasks.json" and not busy:
            busy.append(path)
            raise NativeInstallError("INSTALL_IO_FAILED", stage)
        return original_open(path, stage=stage)

    monkeypatch.setattr(preassembly, "_open_owned_file", open_after_transient_busy)
    with ProfileLease.acquire(profile) as lease:
        result = preassembly.capture_preassembly_upgrade(lease, sandbox=True, _retry_delays=(0,))
    assert busy == [workspace / "dispatch_tasks.json"]
    assert result["capture_succeeded"]
    profile.rename(root / "saved-sandbox-original")
    preassembly.restore_preassembly_upgrade(root / "preassembly-upgrade-backups" / result["bundle_ref"])

    assert (workspace / "factors").is_dir()
    assert {path.relative_to(workspace).as_posix(): path.read_bytes()
            for path in workspace.rglob("*") if path.is_file()} == assets


def test_restore_legacy_v1_bundle_retains_previously_archived_runtime_copy(assembled, monkeypatch):
    leaf = Path("personal-weixin") / "managed-runtime" / ("9" * 32) / "openclaw.json.bak.5"
    (assembled / leaf).parent.mkdir(parents=True)
    (assembled / leaf).write_bytes(b"archived by the prior capture policy")
    inventory = legacy_upgrade._inventory
    with monkeypatch.context() as prior:
        prior.setattr(legacy_upgrade, "_WEIXIN_CACHE_RULES", {})
        prior.setattr(legacy_upgrade, "_inventory", lambda profile, **_: inventory(profile, legacy_cache_rules=True))
        bundle = _capture(assembled)

    assembled.rename(assembled.parent / "saved-v1-original")
    restore_legacy_assembled_upgrade(bundle)
    assert (assembled / leaf).read_bytes() == b"archived by the prior capture policy"


def test_rejects_unexpected_junction_outside_cache_with_prepare_reason(assembled, monkeypatch):
    from aq_next.native_installer import _PREPARE_REASONS

    monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    _make_junction(assembled / "imports" / "unexpected-link", assembled.parent / "outside-target")

    prepared = desktop._prepare_existing_profiles([])
    assert prepared["status"] == "FAILED"
    assert prepared["can_continue"] is False
    assert prepared["error_code"] == "LEGACY_ASSEMBLED_UPGRADE_PATH_REJECTED"
    assert prepared["error_code"] in _PREPARE_REASONS
