"""Windows cold legacy Paper capture and original-location recovery."""
from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sqlite3
import sys

import pytest

from aq_next import desktop
from aq_next.paper_account import initialize_account
from aq_next.paper_account_assembly import RECEIPT_NAME, assemble_account_siblings, inspect_account_assembly
from aq_next.paper_account_config import save_account_configuration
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


def test_refuses_active_sqlite_writer_without_publishing(assembled):
    target = assembled / "activity.sqlite3"
    with closing(sqlite3.connect(target)) as writer:
        writer.execute("CREATE TABLE activity (id INTEGER)")
        writer.execute("INSERT INTO activity VALUES (1)")
        with pytest.raises(LegacyAssembledUpgradeError, match="SOURCE_BUSY_OR_UNSAFE"):
            _capture(assembled)
    assert not list((assembled.parent / "preassembly-upgrade-backups").glob("preassembly-backup-*"))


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
    (runtime_dir / "openclaw.json").write_text('{"cache":true}', encoding="utf-8")
    (runtime_dir / "openclaw-weixin" / "ref-messages.sqlite-wal").write_bytes(b"transient-wal")

    bundle = _capture(assembled)
    assembled.rename(assembled.parent / "saved-junction-original")
    restore_legacy_assembled_upgrade(bundle)

    assert inspect_account_assembly(assembled) == expected
    for rel, content in durable.items():
        assert (assembled / rel).read_bytes() == content
    assert not (assembled / "personal-weixin" / "managed-runtime" / ("9" * 32) / "tmp").exists()
    assert not (assembled / "personal-weixin" / "managed-runtime" / ("9" * 32) / "openclaw.json").exists()
    assert not (assembled / "personal-weixin" / "managed-runtime" / ("9" * 32) / "openclaw-weixin" / "ref-messages.sqlite-wal").exists()


def test_rejects_unexpected_junction_outside_cache_with_prepare_reason(assembled, monkeypatch):
    from aq_next.native_installer import _PREPARE_REASONS

    monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    _make_junction(assembled / "imports" / "unexpected-link", assembled.parent / "outside-target")

    prepared = desktop._prepare_existing_profiles([])
    assert prepared["status"] == "FAILED"
    assert prepared["can_continue"] is False
    assert prepared["error_code"] == "LEGACY_ASSEMBLED_UPGRADE_PATH_REJECTED"
    assert prepared["error_code"] in _PREPARE_REASONS
